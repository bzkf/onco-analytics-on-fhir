"""Run extractions through an OpenAI-compatible Batch API, such as llm-d-batch-gateway.

Instead of one chat completion request per letter, the letters are written into a JSONL
file, uploaded via `/v1/files`, and processed as one job via `/v1/batches`; the results
are then downloaded from the batch's output file. See
https://github.com/llm-d/llm-d-batch-gateway.
"""

import io
import json
import time
from dataclasses import dataclass

import mlflow
from loguru import logger
from mlflow.entities import SpanType
from openai import OpenAI

from .llm import (
    DEFAULT_NUM_CTX,
    DEFAULT_NUM_PREDICT,
    MAX_RETRIES,
    RETRY_TEMPERATURES,
    build_chat_request,
    is_empty_result,
    parse_extraction_result,
    trace_request_preview,
)
from .models import ExtractionResult, LetterDocument
from .prompts import PROMPT_NAME

CHAT_COMPLETIONS_ENDPOINT = "/v1/chat/completions"
TERMINAL_BATCH_STATUSES = {"completed", "failed", "expired", "cancelled"}


@dataclass(frozen=True)
class BatchGatewayConfig:
    url: str
    api_key: str | None = None
    tenant: str | None = None
    tenant_header: str = "X-MaaS-Username"
    batch_size: int = 500
    poll_interval_seconds: float = 10.0
    completion_window: str = "24h"

    def client(self) -> OpenAI:
        headers = {self.tenant_header: self.tenant} if self.tenant else None
        return OpenAI(
            base_url=f"{self.url.rstrip('/')}/v1",
            # The gateway passes the Authorization header through to the inference
            # backend; a placeholder is fine when neither of them checks it.
            api_key=self.api_key or "unused",
            default_headers=headers,
        )


@dataclass
class _Attempt:
    temperature: float
    batch_id: str
    request: dict
    response: dict | None = None
    error: str | None = None
    result: ExtractionResult | None = None


def _run_batch(
    client: OpenAI, config: BatchGatewayConfig, requests: dict[str, dict]
) -> tuple[str, dict[str, dict]]:
    """Submit one batch job, wait for it to finish, and return its output lines by custom_id.

    Every input and output file is deleted from the gateway afterward, so letter text and
    extraction results are not kept in its file store any longer than needed.
    """
    jsonl = "".join(
        json.dumps(
            {
                "custom_id": custom_id,
                "method": "POST",
                "url": CHAT_COMPLETIONS_ENDPOINT,
                "body": body,
            },
            ensure_ascii=False,
        )
        + "\n"
        for custom_id, body in requests.items()
    )
    input_file = client.files.create(
        file=("letters.jsonl", io.BytesIO(jsonl.encode("utf-8")), "application/jsonl"),
        purpose="batch",
    )
    file_ids = [input_file.id]
    try:
        batch = client.batches.create(
            input_file_id=input_file.id,
            endpoint=CHAT_COMPLETIONS_ENDPOINT,
            completion_window=config.completion_window,
        )
        logger.info("  submitted batch {} with {} requests", batch.id, len(requests))
        try:
            batch = _wait_for_batch(client, config, batch.id)
        except KeyboardInterrupt:
            logger.warning("  interrupted, cancelling batch {}", batch.id)
            client.batches.cancel(batch.id)
            raise

        if batch.status != "completed":
            logger.error("  batch {} ended with status '{}'", batch.id, batch.status)
            if batch.errors and batch.errors.data:
                for error in batch.errors.data:
                    logger.error("    {}: {}", error.code, error.message)

        # Even a failed/expired/cancelled batch can have partial results.
        lines: dict[str, dict] = {}
        for file_id in (batch.output_file_id, batch.error_file_id):
            if not file_id:
                continue
            file_ids.append(file_id)
            content = client.files.content(file_id).text
            for raw in content.splitlines():
                if raw.strip():
                    line = json.loads(raw)
                    lines[line["custom_id"]] = line
        return batch.id, lines
    finally:
        for file_id in file_ids:
            try:
                client.files.delete(file_id)
            except Exception as exc:
                logger.warning("  could not delete file {} from the gateway: {}", file_id, exc)


def _wait_for_batch(client: OpenAI, config: BatchGatewayConfig, batch_id: str):
    last_progress = None
    while True:
        batch = client.batches.retrieve(batch_id)
        counts = batch.request_counts
        progress = (
            batch.status,
            counts.completed if counts else None,
            counts.failed if counts else None,
        )
        if progress != last_progress:
            logger.info(
                "  batch {}: {} ({}/{} completed, {} failed)",
                batch_id,
                batch.status,
                counts.completed if counts else "?",
                counts.total if counts else "?",
                counts.failed if counts else "?",
            )
            last_progress = progress
        if batch.status in TERMINAL_BATCH_STATUSES:
            return batch
        time.sleep(config.poll_interval_seconds)


def _apply_output_line(attempt: _Attempt, line: dict | None) -> None:
    if line is None:
        attempt.error = "no result for this request in the batch output"
        return
    if line.get("error"):
        attempt.error = f"{line['error'].get('code')}: {line['error'].get('message')}"
        return
    response = line.get("response") or {}
    attempt.response = response.get("body")
    if response.get("status_code") != 200:
        attempt.error = (
            f"inference request failed with HTTP {response.get('status_code')}: {attempt.response}"
        )
        return
    try:
        content = attempt.response["choices"][0]["message"]["content"]
        attempt.result = ExtractionResult.model_validate_json(content)
    except Exception as exc:
        attempt.error = f"could not parse the model response: {exc}"


def _log_trace(letter: LetterDocument, attempts: list[_Attempt]) -> None:
    """Record one MLflow trace per letter, shaped like the direct path's traces.

    mlflow.openai.autolog() only sees the files/batches API calls, not the chat
    completions the gateway runs on our behalf, so the trace is built after the fact from
    the batch input/output: span timings are therefore not meaningful, only their content.
    """
    with mlflow.start_span(name="extract_genes", span_type=SpanType.CHAIN) as root:
        root.set_inputs({"letter": letter.model_dump(mode="json")})
        mlflow.update_current_trace(
            request_preview=trace_request_preview(letter),
            tags={
                "extraction_retries": str(len(attempts) - 1),
                "extraction_backend": "batch-gateway",
                "batch_ids": ",".join(a.batch_id for a in attempts),
            },
        )
        # Loading the prompt inside the trace links it (mlflow.linkedPrompts), as in
        # extract_genes(); it is cached, so this does not hit the registry again.
        mlflow.genai.load_prompt(f"prompts:/{PROMPT_NAME}@latest")

        for attempt in attempts:
            with mlflow.start_span(
                name="batch_chat_completion", span_type=SpanType.CHAT_MODEL
            ) as span:
                span.set_inputs(attempt.request)
                span.set_attributes({"batch_id": attempt.batch_id})
                span.set_outputs(attempt.response)
                if attempt.error:
                    span.set_status("ERROR")
                    span.set_attributes({"error": attempt.error})
                    continue
            # Re-parse in a parser span so the result renders as a JSON tree, like
            # the direct path's parse_extraction_result span.
            parse_extraction_result(attempt.result.model_dump_json())

        final = attempts[-1]
        root.set_outputs(final.result if final.result is not None else {"error": final.error})
        if final.error:
            root.set_status("ERROR")


def extract_genes_batch(
    letters: dict[str, LetterDocument],
    *,
    config: BatchGatewayConfig,
    model: str,
    num_ctx: int = DEFAULT_NUM_CTX,
    num_predict: int = DEFAULT_NUM_PREDICT,
) -> dict[str, ExtractionResult | Exception]:
    """Extract findings from many letters in batch jobs, keyed by the caller's ids.

    Like extract_genes(), letters with an empty result are retried up to MAX_RETRIES
    times at a small nonzero temperature: each retry round is one more batch with only
    the letters that are still empty. A letter whose request fails maps to an exception.
    """
    client = config.client()
    prompt = mlflow.genai.load_prompt(f"prompts:/{PROMPT_NAME}@latest")
    attempts: dict[str, list[_Attempt]] = {custom_id: [] for custom_id in letters}

    pending = list(letters)
    for round_ in range(MAX_RETRIES + 1):
        if not pending:
            break
        temperature = RETRY_TEMPERATURES[round_]
        if round_ > 0:
            logger.warning(
                "  {} letters with an empty extraction result, retrying with temperature={} "
                "(attempt {}/{})",
                len(pending),
                temperature,
                round_,
                MAX_RETRIES,
            )
        requests = {
            custom_id: build_chat_request(
                letters[custom_id],
                model=model,
                prompt_template=prompt.template,
                temperature=temperature,
                num_ctx=num_ctx,
                num_predict=num_predict,
            )
            for custom_id in pending
        }
        batch_id, lines = _run_batch(client, config, requests)

        still_empty = []
        for custom_id in pending:
            attempt = _Attempt(
                temperature=temperature, batch_id=batch_id, request=requests[custom_id]
            )
            _apply_output_line(attempt, lines.get(custom_id))
            attempts[custom_id].append(attempt)
            if attempt.result is not None and is_empty_result(attempt.result):
                still_empty.append(custom_id)
        pending = still_empty

    results: dict[str, ExtractionResult | Exception] = {}
    for custom_id, letter_attempts in attempts.items():
        _log_trace(letters[custom_id], letter_attempts)
        final = letter_attempts[-1]
        results[custom_id] = final.result if final.result is not None else RuntimeError(final.error)
    return results
