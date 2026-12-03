import argparse
import os
from pathlib import Path

import mlflow
from loguru import logger

from .batch_gateway import BatchGatewayConfig
from .extractor import process_folder
from .llm import DEFAULT_NUM_CTX, DEFAULT_NUM_PREDICT
from .prompts import ensure_system_prompt_registered


def build_parser() -> argparse.ArgumentParser:
    parser = argparse.ArgumentParser(
        prog="extract-genetics",
        description=(
            "Extract gene mutation findings from AML discharge letters using a "
            "locally hosted LLM (via Ollama, or an OpenAI-compatible Batch API such as "
            "llm-d-batch-gateway)."
        ),
    )
    parser.add_argument(
        "--input-dir",
        type=Path,
        required=True,
        help="Folder containing letter files (.yaml/.yml) produced by prepare-letters",
    )
    parser.add_argument(
        "--output-dir",
        type=Path,
        required=True,
        help="Folder to write per-letter JSON results and a combined CSV",
    )
    parser.add_argument(
        "--model",
        default="llama3.1",
        help=(
            "Ollama model tag to use (default: %(default)s); with --batch-gateway-url, the "
            "model name the gateway's inference backend serves"
        ),
    )
    parser.add_argument(
        "--host",
        default="http://localhost:11434",
        help="Ollama server host (default: %(default)s); unused with --batch-gateway-url",
    )
    parser.add_argument(
        "--overwrite",
        action="store_true",
        help="Reprocess letters even if a result JSON already exists",
    )
    parser.add_argument(
        "--num-ctx",
        type=int,
        default=DEFAULT_NUM_CTX,
        help="Ollama context window size in tokens (default: %(default)s)",
    )
    parser.add_argument(
        "--num-predict",
        type=int,
        default=DEFAULT_NUM_PREDICT,
        help="Max tokens the model may generate for one response (default: %(default)s)",
    )
    parser.add_argument(
        "--mlflow-tracking-uri",
        default=None,
        help="MLflow tracking URI (default: local sqlite:///mlflow.db)",
    )
    parser.add_argument(
        "--mlflow-experiment",
        default="extract-genetics",
        help="MLflow experiment name (default: %(default)s)",
    )

    batch = parser.add_argument_group(
        "batch gateway",
        "Submit the letters as batch jobs to an OpenAI-compatible Batch API "
        "(/v1/files + /v1/batches), such as llm-d-batch-gateway, instead of sending one "
        "request per letter to Ollama.",
    )
    batch.add_argument(
        "--batch-gateway-url",
        default=None,
        help="Batch API base URL without /v1, e.g. http://localhost:8000. Enables batch mode.",
    )
    batch.add_argument(
        "--batch-gateway-api-key",
        default=None,
        help="Bearer token sent to the gateway (default: $BATCH_GATEWAY_API_KEY, if set)",
    )
    batch.add_argument(
        "--batch-gateway-tenant",
        default=None,
        help="Tenant name sent in --batch-gateway-tenant-header (default: none)",
    )
    batch.add_argument(
        "--batch-gateway-tenant-header",
        default="X-MaaS-Username",
        help="Header the gateway reads the tenant from (default: %(default)s)",
    )
    batch.add_argument(
        "--batch-size",
        type=int,
        default=500,
        help="Letters per batch job (default: %(default)s)",
    )
    batch.add_argument(
        "--batch-poll-interval",
        type=float,
        default=10.0,
        help="Seconds between batch status checks (default: %(default)s)",
    )
    batch.add_argument(
        "--batch-completion-window",
        default="24h",
        help="Completion window of each batch job (default: %(default)s)",
    )
    return parser


def main() -> None:
    parser = build_parser()
    args = parser.parse_args()

    if args.mlflow_tracking_uri:
        mlflow.set_tracking_uri(args.mlflow_tracking_uri)
    mlflow.set_experiment(args.mlflow_experiment)
    mlflow.openai.autolog()

    batch_gateway = None
    if args.batch_gateway_url:
        if args.batch_size < 1:
            parser.error("--batch-size must be at least 1")
        batch_gateway = BatchGatewayConfig(
            url=args.batch_gateway_url,
            api_key=args.batch_gateway_api_key or os.environ.get("BATCH_GATEWAY_API_KEY"),
            tenant=args.batch_gateway_tenant,
            tenant_header=args.batch_gateway_tenant_header,
            batch_size=args.batch_size,
            poll_interval_seconds=args.batch_poll_interval,
            completion_window=args.batch_completion_window,
        )
        logger.info("Using batch gateway at {}", args.batch_gateway_url)

    prompt = ensure_system_prompt_registered()
    logger.info("Using prompt '{}' version {}", prompt.name, prompt.version)

    process_folder(
        args.input_dir,
        args.output_dir,
        model=args.model,
        host=args.host,
        overwrite=args.overwrite,
        num_ctx=args.num_ctx,
        num_predict=args.num_predict,
        batch_gateway=batch_gateway,
    )


if __name__ == "__main__":
    main()
