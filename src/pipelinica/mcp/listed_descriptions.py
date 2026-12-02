"""The descriptions the reviewed client (the ChatGPT directory app, docs/mcp-listing-chatgpt.md)
keeps while OpenAI reviews it: the shared tools' wording before 2026-12-01's rewrite for Claude's
directory (tool descriptions say what a tool does, never how the model should behave; the guidance
moved to the server's instructions). After OpenAI's approval the app moves to the new wording, and
this module goes."""

DESCRIPTIONS = {
    "answer_pipeline_step": (
        "Answers the draft's current step and gives the next one; a wrong answer gives the\n"
        "same step again with `message` saying what to change. At the step `review`, show the\n"
        "user the summary and ask before create_pipeline."
    ),
    "create_pipeline": (
        "Creates the draft's pipeline once its step is review and the user agreed to its\n"
        "summary, and queues its first refresh. Within the plan's active pipelines."
    ),
    "delete_pipeline": (
        "Deletes a pipeline for good: its refreshes stop; the data it exported stays in\n"
        "the destination. Refused unless `confirmed` is true: ask the user first."
    ),
    "describe_fields": (
        "The fields a report can ask at a level: dimensions and metrics (with descriptions\n"
        "when searching), the ones every row has (`always`), and calculated ratios with their\n"
        "formulas (ask their inputs, then compute them from the sums)."
    ),
    "describe_source": (
        "A platform's settings (choices such as the ad account: fill them with list_options),\n"
        "report levels, presets (ready field lists), the periods one row can cover, and how far\n"
        "back it keeps data."
    ),
    "get_playbook": (
        "A senior marketer's method for the task, step by step: what to learn from the\n"
        "user and their website first, what to check before spending, which tools to read,\n"
        "and when to ask the user. Call it before an open-ended task and follow it; a direct\n"
        "question or one clear instruction (yesterday's spend, pause this campaign) needs\n"
        "none."
    ),
    "list_options": (
        "The choices of one setting, such as the ad accounts a connection can read. Pass the\n"
        "chosen option's `settings` to run_report as they are."
    ),
    "run_report": (
        "The platform's rows for the fields over the dates, as a table: at most 1,000 rows and\n"
        "about 30,000 characters (`more_rows` counts the rest: ask fewer days, fields or a longer\n"
        "period). `descriptions` says what a column means (currency, attribution, caveats): "
        "read it\n"
        "before explaining a number. Every row has the `always` fields. A week, month or year row\n"
        "counts its whole period and is dated by its first day. A refusal says what to change."
    ),
    "start_pipeline": (
        "Starts a draft of a new pipeline, as the app's wizard does, and answers its first\n"
        "step (each side's connection, then its settings, the source's first day, the\n"
        "schedule). Answer each step with answer_pipeline_step. Nothing is created yet."
    ),
}
