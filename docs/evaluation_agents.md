# Agents: Gemini against rules

Model: `gemini-3.5-flash-lite`. Same 2 High-priority events, each mode on its own database copy.

| metric | value |
|---|---|
| events | 2 |
| decision_agreement | 0/2 |
| assessment_agreement | 3/4 |
| decisions_rules | {'escalate': 2} |
| decisions_llm | {'proceed_with_conditions': 2} |
| avg_seconds_rules | 0.03 |
| avg_seconds_llm | 66.66 |
| llm_calls_per_event | 3.0 |
| llm_reasoning_labels | {'gemini': 6} |
| fallback_rate | 0/6 |
| failed_events | {'rules': [], 'llm': []} |

| event | rules decision | Gemini decision | Gemini labels | Gemini calls | s (rules / Gemini) |
|---|---|---|---|---|---|
| REQ_00057 | escalate | proceed_with_conditions | water=gemini, road=gemini, coordinator=gemini | 3 | 0.03 / 68.7 |
| REQ_00058 | escalate | proceed_with_conditions | traffic=gemini, road=gemini, coordinator=gemini | 3 | 0.03 / 64.62 |
