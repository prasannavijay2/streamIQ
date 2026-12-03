"""Deterministic mock AI analysis provider for testing and offline Docker demos.

Notes:
- Makes zero external LLM API calls and does not require GROQ_API_KEY.
- Never used as an automatic fallback when AI_PROVIDER=groq.
"""

from streaming.schemas import AIAnalysis

MOCK_MODEL_NAME = "mock-deterministic"


def build_mock_analysis(prompt_text: str) -> AIAnalysis:
    """Return a deterministic, schema-validated AIAnalysis from feedback text."""
    lower = prompt_text.lower()

    # Critical security / fraud / escalation cases
    if any(
        kw in lower
        for kw in (
            "unfamiliar ip",
            "security",
            "breach",
            "unauthorized",
            "lock my sessions",
            "fraud",
            "critical",
        )
    ):
        return AIAnalysis(
            sentiment="negative",
            category="security",
            priority="critical",
            emotion="angry",
            summary="Mock analysis: Potential account security incident requiring immediate escalation.",
            recommended_action="Lock active sessions and escalate immediately to security response.",
            department="security",
            requires_escalation=True,
            keywords=["security", "escalation", "mock"],
        )

    if any(kw in lower for kw in ("charged twice", "double charge", "billing error")):
        return AIAnalysis(
            sentiment="negative",
            category="payment",
            priority="critical",
            emotion="frustrated",
            summary="Mock analysis: Duplicate payment charge reported by customer.",
            recommended_action="Verify duplicate transaction and initiate immediate refund review.",
            department="billing",
            requires_escalation=True,
            keywords=["payment", "duplicate_charge", "mock"],
        )

    if any(kw in lower for kw in ("but", "however", "although")) and any(
        kw in lower for kw in ("good", "fast", "great", "helpful", "love")
    ):
        return AIAnalysis(
            sentiment="mixed",
            category="performance",
            priority="medium",
            emotion="concerned",
            summary="Mock analysis: Mixed feedback praising features while noting an issue.",
            recommended_action="Acknowledge positive feedback and investigate reported friction.",
            department="technical_support",
            requires_escalation=False,
            keywords=["mixed", "performance", "mock"],
        )

    if any(kw in lower for kw in ("refund", "cancel")):
        return AIAnalysis(
            sentiment="negative",
            category="refund",
            priority="high",
            emotion="disappointed",
            summary="Mock analysis: Customer requested subscription cancellation or refund.",
            recommended_action="Route to billing team to process refund eligibility.",
            department="billing",
            requires_escalation=False,
            keywords=["refund", "billing", "mock"],
        )

    if any(kw in lower for kw in ("crash", "broken", "error", "fail", "bug", "slow")):
        return AIAnalysis(
            sentiment="negative",
            category="technical_issue",
            priority="high",
            emotion="frustrated",
            summary="Mock analysis: Technical issue or application failure reported.",
            recommended_action="Assign to technical support for reproduction and triage.",
            department="technical_support",
            requires_escalation=False,
            keywords=["technical_issue", "triage", "mock"],
        )

    if any(kw in lower for kw in ("great", "fast", "love", "awesome", "excellent", "smooth", "super")):
        return AIAnalysis(
            sentiment="positive",
            category="product_feedback",
            priority="low",
            emotion="happy",
            summary="Mock analysis: Positive customer feedback on product experience.",
            recommended_action="Log positive sentiment for product analytics.",
            department="product",
            requires_escalation=False,
            keywords=["positive", "product", "mock"],
        )

    return AIAnalysis(
        sentiment="neutral",
        category="general_inquiry",
        priority="low",
        emotion="neutral",
        summary="Mock analysis: General customer inquiry received.",
        recommended_action="Route to general support queue for standard follow-up.",
        department="general",
        requires_escalation=False,
        keywords=["inquiry", "general", "mock"],
    )
