"""Privacy-filtered failure diagnostics. Advice is for display only."""
import hashlib
import json
import os
import re
import urllib.error
import urllib.request

from workflows import OPS


PROMPT_VERSION = 2
SYSTEM_PROMPT = (
    "Suggest one diagnostic and a safe fix for this automation failure. "
    "Never assume a submission failed. Be concise."
)
DEFAULT_ENDPOINT = "https://api.openai.com/v1/chat/completions"
MAX_COMPLETION = 160
VERIFY_WRITE = "Verify the outcome at the destination first. Retry only if nothing was applied. "

LOCAL_TIPS = {
    "HTTP 429": "Respect Retry-After and increase the workflow's start interval.",
    "HTTP 401": "Check the credentials and the configured API origin or browser sign-in.",
    "HTTP 403": "Check the account's permissions for this resource.",
    "HTTP 404": "Check the URL and resource identifier after input substitution.",
    "browser unavailable; install Playwright and Chromium (see README)":
        "Check the Playwright installation and the configured Chrome, Edge or Chromium browser.",
    "invalid browser target or output name": "Check for blank selectors or duplicate output names.",
    "response over 2 MiB; request fewer fields": "Narrow the query or paginate the response at the source.",
    "result over 16 KiB; narrow the extraction": "Select fewer JSON fields or smaller browser reads.",
    "result is not valid UTF-8 JSON": "Check extracted values for invalid Unicode or non-finite numbers.",
    "missing JSON field or invalid JSON": "Inspect the response format and the configured JSON paths.",
}


def builtin_advice(code, read_only):
    tip = LOCAL_TIPS.get(code)
    if re.fullmatch(r"step \d+ [a-z]+: ambiguous selector", code):
        tip = "Narrow the selector at the indicated step until it matches one intended element."
    if tip:
        return tip if read_only else VERIFY_WRITE + tip
    return None


def diagnostic_context(job, code):
    """Keep the numbered error and its neighbors. Never include step arguments."""
    plan = json.loads(job["plan"])
    context = {"engine": plan["type"], "error": code, "read_only": bool(job["readonly"]),
               "tries": job["tries"]}
    if plan["type"] != "browser":
        return context
    ops = [s[0] if s[0] in OPS else "unknown" for s in plan["steps"]]
    match = re.match(r"step (\d+) ([a-z]+):", code)
    if os.getenv("DAYMILL_AI_FULL_STEPS") == "1" or len(ops) <= 8:
        context["steps"] = ops
    elif match and 1 <= int(match[1]) <= len(ops):
        index = int(match[1]) - 1
        start = max(0, index - 1)
        context.update(step_count=len(ops), steps=ops[start:index+2])
        if start:
            context["first_step"] = start + 1
            context["earlier_ops"] = list(dict.fromkeys(ops[:start]))
    else:
        context.update(step_count=len(ops), steps=ops[:4] + ["..."] + ops[-3:])
    return context


def brief_json(obj):
    return json.dumps(obj, separators=(",", ":"), ensure_ascii=False, allow_nan=False)


def diagnostic_key(context, local, scope=None):
    if local:
        identity = ["local", context["engine"], context["error"], context["read_only"], local]
    else:
        identity = [PROMPT_VERSION, SYSTEM_PROMPT, MAX_COMPLETION, os.getenv("DAYMILL_AI_URL", DEFAULT_ENDPOINT),
                    os.getenv("DAYMILL_AI_MODEL"), scope, context]
    return hashlib.sha256(brief_json(identity).encode()).hexdigest()


def token_allowance(context):
    # Conservative estimate for byte-based tokenizers, including chat framing and the full reply.
    return len(SYSTEM_PROMPT.encode()) + len(brief_json(context).encode()) + 64 + MAX_COMPLETION


def reported_usage(data):
    usage = data.get("usage") if isinstance(data, dict) else None
    if not isinstance(usage, dict):
        return None, None, None

    def count(*keys):
        for key in keys:
            n = usage.get(key)
            if type(n) is int and 0 <= n < 2**63:
                return n
        return None

    total = count("total_tokens")
    inputs = count("prompt_tokens", "input_tokens")
    outputs = count("completion_tokens", "output_tokens")
    if total is None and inputs is not None and outputs is not None and inputs + outputs < 2**63:
        total = inputs + outputs
    return total, inputs, outputs


class AdviceResponseError(ValueError):
    def __init__(self, usage):
        super().__init__("AI returned no usable diagnostic.")
        self.usage = usage


def model_advice(context, *, breakdown=False):
    headers = {"Content-Type": "application/json"}
    if os.getenv("DAYMILL_AI_KEY"):
        headers["Authorization"] = "Bearer " + os.environ["DAYMILL_AI_KEY"]
    body = {"model": os.environ["DAYMILL_AI_MODEL"], "max_completion_tokens": MAX_COMPLETION,
            "messages": [{"role": "system", "content": SYSTEM_PROMPT},
                         {"role": "user", "content": brief_json(context)}]}
    req = urllib.request.Request(os.getenv("DAYMILL_AI_URL", DEFAULT_ENDPOINT),
                                 data=brief_json(body).encode(), headers=headers)
    try:
        with urllib.request.urlopen(req, timeout=20) as res:
            data = json.loads(res.read(65536))
    except urllib.error.HTTPError as exc:
        with exc:
            data = json.loads(exc.read(65536))
        raise AdviceResponseError(reported_usage(data)) from None

    # Invalid, refused and truncated answers can still be billed. Never cache them.
    usage = reported_usage(data)
    try:
        choice = data["choices"][0]
        reply = choice["message"]
        message = reply["content"]
        if (choice.get("finish_reason") not in (None, "stop") or reply.get("refusal")
                or not isinstance(message, str) or not message.strip() or len(message) > 1200):
            raise ValueError
        message.encode("utf-8")
    except (IndexError, KeyError, TypeError, ValueError):
        raise AdviceResponseError(usage) from None
    return message, usage if breakdown else usage[0]
