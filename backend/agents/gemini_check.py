"""
One tiny live call to check your Gemini key, model and quota BEFORE running the agents.

    python -m backend.agents.gemini_check
"""
import json

from backend.agents.llm import LLMBadOutput, LLMUnavailable, make_client
from backend.config import GEMINI_MODEL


def main():
    try:
        client, description = make_client("llm")
        print(f"Using {description}")
        answer, meta = client.generate_json(
            "You answer with one JSON object and nothing else.",
            'Return {"ok": true, "city": "<the capital of Karnataka>"}')
    except (LLMUnavailable, LLMBadOutput) as exc:
        print(f"FAILED: {exc}")
        print(f"Hint: check GEMINI_API_KEY, and that the model '{GEMINI_MODEL}' has free-tier quota in Google AI Studio "
              f"(set GEMINI_MODEL to another model if not).")
        raise SystemExit(1)
    print("Gemini answered:", json.dumps(answer))
    print("Call details:   ", json.dumps(meta))
    print("OK: the agents can use Gemini.")


if __name__ == "__main__":
    main()