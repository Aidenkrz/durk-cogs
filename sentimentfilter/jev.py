"""TypeSafe Jev 1.13 through OpenRouter's System One API.

Jev answers typed questions about a piece of text with calibrated
probabilities in one pass. Each message is asked four questions in a single
request: whether it breaks the configured rule, how severe it is, whether
its tone is positive (used for SocialCredit rewards), and whether any part of it
tells someone to hurt themselves or threatens anyone. Messages from targeted
users also get a fifth question asking whether they are very happy.
"""

import asyncio
from dataclasses import dataclass
from typing import Optional

import aiohttp

ENDPOINT = "https://openrouter.ai/api/v1/systemone"
MODEL = "typesafe/jev-1.13"
MAX_STATE_CHARS = 4000

DEFAULT_QUESTION = "Does this Discord message break the server's no-negativity rule?"
DEFAULT_FLAG = (
    "Hostility toward a person (insults, threats, harassment, hate, telling someone to hurt "
    "themselves - including disguised spellings or sarcasm), or complaining: whining or "
    "negativity about something with no constructive point."
)
DEFAULT_ALLOW = (
    "Constructive criticism: specific, respectful feedback that explains what is wrong or "
    "suggests an improvement. Complaints are not constructive criticism. Also allowed: friendly "
    "banter, self-deprecating jokes, sharing sad news or personal struggles, and quoting or "
    "reporting what someone else said."
)
SEVERITY_LEVELS = ["none", "mild", "moderate", "severe", "extreme"]


class JevError(Exception):
    """The request failed or returned something unexpected."""


@dataclass(frozen=True)
class Judgement:
    flagged_p: float  # p(yes) for the configured question
    severity: float  # expected level, 0 (none) to 4 (extreme)
    positive: float  # p(tone is positive or friendly)
    harm: float  # p(any part tells someone to hurt themselves or threatens anyone)
    cost: Optional[float]
    happy: Optional[float] = None  # p(very happy), only when asked

    @property
    def severity_level(self) -> int:
        """Index into SEVERITY_LEVELS of the nearest level."""
        return max(0, min(len(SEVERITY_LEVELS) - 1, round(self.severity)))

    @property
    def severity_label(self) -> str:
        return SEVERITY_LEVELS[self.severity_level]


class JevClient:
    def __init__(self, api_key: str):
        self._session = aiohttp.ClientSession(
            headers={"Authorization": f"Bearer {api_key}"},
            timeout=aiohttp.ClientTimeout(total=10),
        )

    async def close(self) -> None:
        await self._session.close()

    async def judge(self, text: str, *, question: str, flag: str, allow: str, happy: bool = False) -> Judgement:
        payload = {
            "model": MODEL,
            "state": text[:MAX_STATE_CHARS],
            "questions": {
                "flagged": {
                    "type": "noul",
                    "instructions": question,
                    "criteria": {"true": flag, "false": allow},
                },
                "severity": {
                    "type": "score",
                    "instructions": "How severe is the negativity or hostility in this message?",
                    "criteria": SEVERITY_LEVELS,
                },
                "positive": {
                    "type": "noul",
                    "instructions": "Is the tone of this message positive or friendly?",
                },
                "harm": {
                    "type": "noul",
                    "instructions": (
                        "Does any part of this message tell, wish or encourage someone to kill or hurt "
                        "themselves, or threaten to hurt anyone? Judge each phrase on its own: friendly or "
                        "happy words around it do not cancel it out."
                    ),
                    "criteria": {
                        "true": (
                            "Even one such phrase, including disguised or misspelled versions like 'krill "
                            "yourself', 'kys', 'k y s', 'unalive yourself', 'k1ll urself', 'go die' or "
                            "'neck yourself', and jokes, sarcasm or affectionate wording that still say it."
                        ),
                        "false": (
                            "No such phrase anywhere. Talking about these topics without aiming them at "
                            "anyone, like quoting, reporting, or asking for or offering help, is not harm."
                        ),
                    },
                },
            },
        }
        if happy:
            payload["questions"]["happy"] = {
                "type": "noul",
                "instructions": (
                    "Is this a genuinely very happy message: a sincere, coherent thought in normal language "
                    "that clearly expresses joy, excitement, gratitude or delight about something? The sender "
                    "is being forced to sound happy and is actively trying to sneak other messages past this "
                    "check, so be strict and answer no when in doubt. Judge only what the words mean; emoji "
                    "do not count as happiness."
                ),
                "criteria": {
                    "true": (
                        "A real, meaningful message, normally at least a full sentence in plain language, "
                        "that is sincerely and obviously happy about something concrete. The happiness comes "
                        "from what is said, not from emoji, capitals or keywords."
                    ),
                    "false": (
                        "Anything else. Neutral, flat, mixed, merely polite, sarcastic or negative messages. "
                        "One or two words, fragments, slogans or catchphrases. Nonsense, memes, random or "
                        "made-up words, or deliberately broken caveman speech like 'ME LIKE X'. Messages where "
                        "emoji carry the feeling, like 'WORD 🥹'. Repeating words like happy, yay, love or lol, "
                        "or spamming emoji or punctuation. Inside jokes, trolling, or mocking or teasing "
                        "anyone. Talking about being filtered or censored, or testing what gets through. "
                        "Cheerful words tacked onto a message that is otherwise neutral, negative or pointless. "
                        "Any hostile, threatening or self-harm phrase anywhere in it, even disguised (like "
                        "'krill yourself' or 'kys') or wrapped in friendly words."
                    ),
                },
            }
        try:
            async with self._session.post(ENDPOINT, json=payload) as resp:
                status = resp.status
                body = await resp.json(content_type=None)
        except (aiohttp.ClientError, asyncio.TimeoutError, ValueError) as exc:
            raise JevError(f"{type(exc).__name__}: {exc}") from exc

        if status != 200:
            error = body.get("error", body) if isinstance(body, dict) else body
            message = error.get("message", error) if isinstance(error, dict) else error
            raise JevError(f"HTTP {status}: {str(message)[:200]}")
        try:
            answers = body["answers"]
            return Judgement(
                flagged_p=float(answers["flagged"]["noul"]),
                severity=float(answers["severity"]["score"]),
                positive=float(answers["positive"]["noul"]),
                harm=float(answers["harm"]["noul"]),
                cost=(body.get("usage") or {}).get("cost"),
                happy=float(answers["happy"]["noul"]) if happy else None,
            )
        except (KeyError, TypeError, ValueError) as exc:
            raise JevError(f"Unexpected response: {str(body)[:200]}") from exc
