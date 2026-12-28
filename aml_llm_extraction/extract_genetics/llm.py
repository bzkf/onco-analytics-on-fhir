import os
from typing import Literal

import mlflow
from loguru import logger
from mlflow.entities import SpanType
from openai import OpenAI, omit

from .models import ExtractionResult, LetterDocument
from .prompts import PROMPT_NAME

# Sometimes the model returns an empty result (no genes, no karyotypes) even though the
# same wording is correctly extracted elsewhere - retry a few times at a small nonzero
# temperature to nudge it off whatever produced the empty response, capped at 0.1 so it
# never strays far enough from temperature=0 to start hallucinating.
MAX_RETRIES = 3
RETRY_TEMPERATURES = [0.0, 0.1, 0.1, 0.1]

# Defaults for the Ollama context window / max output tokens, overridable via
# extract-genetics --num-ctx/--num-predict for models with different context limits.
DEFAULT_NUM_CTX = 32000
DEFAULT_NUM_PREDICT = 16000

# A local Ollama's OpenAI-compatible API, the default for extract-genetics --openai-endpoint.
DEFAULT_OPENAI_ENDPOINT = "http://localhost:11434/v1"

# Ollama ignores the API key, but the openai client requires a non-empty one.
DEFAULT_API_KEY = "ollama"

DEFAULT_PROMPT_URI = f"prompts:/{PROMPT_NAME}@latest"

# The reasoning_effort values Ollama's OpenAI-compatible API accepts. "none" maps to
# think=false, turning off the thinking phase of reasoning models.
REASONING_EFFORTS = ("none", "low", "medium", "high")
ReasoningEffort = Literal["none", "low", "medium", "high"]


def _build_user_message(letter: LetterDocument) -> str:
    parts = []
    if letter.document_date:
        parts.append(f"## Document date\n{letter.document_date}")
    if letter.diagnosis_text:
        parts.append(f"## Diagnosis summary\n{letter.diagnosis_text}")
    if letter.therapie_text:
        parts.append(f"## Therapy/follow-up timeline\n{letter.therapie_text}")
    if letter.histologie_text:
        parts.append(f"## Histology/cytology\n{letter.histologie_text}")
    if letter.molekularpatho_text:
        parts.append(f"## Molecular pathology/cytogenetics\n{letter.molekularpatho_text}")
    if letter.immunhisto_text:
        parts.append(f"## Immunohistochemistry/immunophenotyping\n{letter.immunhisto_text}")
    if letter.initial_risk_stratification_text:
        parts.append(f"## Initial risk stratification\n{letter.initial_risk_stratification_text}")
    if letter.befund_text:
        parts.append(f"## Pathology report\n{letter.befund_text}")
    return "\n\n".join(parts)


def _trace_request_preview(letter: LetterDocument) -> str:
    parts = [
        letter.patient_id,
        letter.account_id,
        letter.document_date,
        letter.template_name,
    ]
    return " / ".join(part for part in parts if part)


def _is_empty_result(result: ExtractionResult) -> bool:
    return not result.genes and not result.karyotypes and not result.eln_risk


def _get_api_key() -> str:
    # Read from the environment here rather than passed through extract_genes(), since
    # @mlflow.trace records that function's arguments and would store the key in the trace.
    # `or` also covers a variable that is set but empty, as docker compose does by default.
    return os.environ.get("OPENAI_API_KEY") or DEFAULT_API_KEY


def _call_llm(
    letter: LetterDocument,
    *,
    model: str,
    base_url: str,
    prompt_template: str,
    temperature: float,
    num_ctx: int,
    num_predict: int,
    reasoning_effort: ReasoningEffort | None,
) -> ExtractionResult:
    # Ollama exposes an OpenAI-compatible API; going through the openai client (rather
    # than the native ollama client) lets mlflow.openai.autolog() trace these calls.
    client = OpenAI(base_url=base_url, api_key=_get_api_key())
    response = client.chat.completions.create(
        model=model,
        messages=[
            {"role": "system", "content": prompt_template},
            {"role": "user", "content": _build_user_message(letter)},
        ],
        response_format={
            "type": "json_schema",
            "json_schema": {
                "name": "extraction_result",
                "schema": ExtractionResult.model_json_schema(),
                "strict": True,
            },
        },
        temperature=temperature,
        # Left out when unset, so the model's default applies.
        reasoning_effort=reasoning_effort if reasoning_effort is not None else omit,
        extra_body={"options": {"num_ctx": num_ctx, "num_predict": num_predict}},
    )
    content = response.choices[0].message.content
    if content is None:
        raise ValueError("The LLM returned an empty response")

    # The autologged chat span holds the completion as the raw JSON string the model
    # emitted, which the MLflow UI renders as plain text (there is no attribute to tell it
    # the content is JSON). Parsing in its own span gives the UI a structured span output
    # it renders as a JSON tree, one per attempt including retries.
    with mlflow.start_span(name="parse_extraction_result", span_type=SpanType.PARSER) as span:
        result = ExtractionResult.model_validate_json(content)
        span.set_outputs(result)
    return result


@mlflow.trace
def extract_genes(
    letter: LetterDocument,
    *,
    model: str,
    base_url: str,
    num_ctx: int = DEFAULT_NUM_CTX,
    num_predict: int = DEFAULT_NUM_PREDICT,
    reasoning_effort: ReasoningEffort | None = None,
    prompt_uri: str = DEFAULT_PROMPT_URI,
) -> ExtractionResult:
    # Replace the default request preview (a JSON dump of the raw letter, including the
    # full therapy text) with a short, human-readable identifier for the MLflow UI.
    mlflow.update_current_trace(request_preview=_trace_request_preview(letter))

    # Loading the prompt inside the traced call (rather than passing an already-resolved
    # PromptVersion in) is what makes MLflow auto-link it to this trace (mlflow.linkedPrompts).
    prompt = mlflow.genai.load_prompt(prompt_uri)

    attempt = 0
    result = _call_llm(
        letter,
        model=model,
        base_url=base_url,
        prompt_template=prompt.template,
        temperature=RETRY_TEMPERATURES[attempt],
        num_ctx=num_ctx,
        num_predict=num_predict,
        reasoning_effort=reasoning_effort,
    )
    while _is_empty_result(result) and attempt < MAX_RETRIES:
        attempt += 1
        temperature = RETRY_TEMPERATURES[attempt]
        logger.warning(
            "Empty extraction result for {}/{}, retrying with temperature={} (attempt {}/{})",
            letter.patient_id,
            letter.account_id,
            temperature,
            attempt,
            MAX_RETRIES,
        )
        result = _call_llm(
            letter,
            model=model,
            base_url=base_url,
            prompt_template=prompt.template,
            temperature=temperature,
            num_ctx=num_ctx,
            num_predict=num_predict,
            reasoning_effort=reasoning_effort,
        )

    mlflow.update_current_trace(tags={"extraction_retries": str(attempt)})
    return result
