"""Synthetic customer feedback templates and supported sources for StreamIQ.

All templates are strictly synthetic and intentionally omit any pre-computed
AI labels (sentiment, category, priority) so downstream LLM processing remains
realistic.
"""

SUPPORTED_SOURCES: tuple[str, ...] = (
    "website",
    "mobile_app",
    "email",
    "support_chat",
)

# 65 realistic synthetic feedback templates across 10 domains:
# payment issues, technical issues, delivery problems, customer support,
# account access, product feedback, refund requests, general inquiries,
# security concerns, and performance issues.
FEEDBACK_TEMPLATES: tuple[str, ...] = (
    # --- Payment issues (7) ---
    "My card was charged twice for order #48219 and only one invoice shows up.",
    "Apple Pay keeps failing at checkout with an unknown payment gateway error.",
    "Payment went through on my bank statement, yet the order status still says pending.",
    "Trying to update my expired credit card throws a 422 validation error every time.",
    "Why was an international transaction fee added when I paid in USD?",
    "Checkout hangs indefinitely after entering the 3D Secure verification code.",
    "Billing worked fine last month, but today my corporate Visa was declined despite sufficient funds.",
    # --- Technical issues (7) ---
    "The mobile app crashes immediately whenever I open the attachments tab on Android 14.",
    "Exporting monthly reports to CSV produces an empty file with only headers.",
    "Dark mode looks great, except the dropdown text becomes unreadable white-on-white.",
    "Push notifications stopped arriving after yesterday's iOS update.",
    "Webhooks are firing twice for the same event, causing duplicate entries on our side.",
    "The search bar resets my active filters every time I press backspace.",
    "Upload progress freezes at 99% for PDFs larger than 5 MB.",
    # --- Delivery problems (7) ---
    "Package arrived three days late and the outer box was soaked in rain.",
    "Tracking number has been stuck at 'Label Created' for five business days.",
    "Courier left the parcel at the wrong building entrance without ringing the bell.",
    "Express next-day delivery took four days, though the item itself arrived intact.",
    "Only two of the three items I ordered were inside the shipment.",
    "Delivery driver was super polite, even though the time window shifted twice.",
    "My address includes an apartment unit, but the shipping label dropped it completely.",
    # --- Customer support (7) ---
    "Support agent Maya resolved my billing question in under five minutes!",
    "I waited 45 minutes on live chat only for the session to disconnect right when an agent joined.",
    "Email support gave me a copy-paste reply that didn't address my actual error.",
    "Phone support was friendly, though I had to repeat my ticket details to three different reps.",
    "Thank you for escalating my urgent request so quickly this morning.",
    "Still waiting for a follow-up on ticket #90412 from four days ago.",
    "The chatbot kept looping me back to the FAQ instead of connecting me to a human.",
    # --- Account access (6) ---
    "Password reset link says expired even when I click it within 30 seconds.",
    "Locked out of my account after enabling 2FA—backup codes aren't being accepted.",
    "SSO login with Okta redirects to a blank white screen in Firefox.",
    "I changed my email address yesterday and now all my saved projects are missing.",
    "Account verification SMS never arrives on my carrier.",
    "Signing in with Google worked smoothly, though I wish I could unlink it later.",
    # --- Product feedback (7) ---
    "Love the new analytics overview—clean layout and super easy to scan.",
    "The new dashboard looks modern, though it takes more clicks to reach the export button.",
    "Would be awesome to have keyboard shortcuts for archiving items.",
    "Overall a solid product, but the mobile layout feels cramped on smaller screens.",
    "The onboarding checklist helped our team get up and running in one afternoon.",
    "Pricing tiers are fair, yet locking audit logs behind Enterprise makes it tough for small teams.",
    "The recent redesign is fast, even if I still miss the old compact table view.",
    # --- Refund requests (6) ---
    "Please cancel my annual renewal and issue a refund—I forgot to turn off auto-renew.",
    "Returned the defective headphones last Tuesday; still waiting for my refund confirmation.",
    "I was billed for the Pro plan after downgrading to Starter three days before the cycle ended.",
    "Received a damaged mug and would prefer a full refund rather than a replacement.",
    "Refund was processed in 48 hours—appreciate the hassle-free experience.",
    "Why does a digital subscription refund take 10 to 14 business days?",
    # --- General inquiries (6) ---
    "Do you offer volume discounts for nonprofits with more than 25 seats?",
    "Where can I download last year's VAT invoices for accounting?",
    "Is there an API rate limit difference between the Starter and Growth plans?",
    "Can we migrate existing workspace data from EU to US hosting?",
    "Just checking whether your service supports SAML 2.0 on the Team plan.",
    "Do you have a public status page where we can subscribe to maintenance alerts?",
    # --- Security concerns (6) ---
    "I received a login alert from an unfamiliar IP in Frankfurt—please lock my sessions immediately!",
    "Why is there no option to view active sessions and sign out of all devices?",
    "Detected suspicious password reset emails I did not request; please investigate urgently.",
    "Great that you added hardware security key support—setup took less than a minute.",
    "Your API keys are displayed in plain text in the dashboard after creation, which feels risky.",
    "Is customer data encrypted at rest and in transit, and are you SOC 2 Type II certified?",
    # --- Performance issues (6) ---
    "Page load times have spiked to 12+ seconds since this morning's release.",
    "Real-time charts lag badly whenever more than 500 rows are displayed.",
    "API latency is noticeably faster this week—our P95 dropped below 120ms!",
    "The app runs smoothly on desktop, but scrolling on mobile stutters constantly.",
    "Bulk import timed out at 504 Gateway Timeout after waiting two minutes.",
    "Search queries are fast in the morning, yet slow to a crawl around noon UTC.",
)
