"""The email DontForget sends to the Emailer for a suggestion."""

SUBJECT = "Don't forget to check this out!"


def email_for(address: str, suggestion: dict) -> dict:
    """The email request, as the Emailer takes it: { email, subject, body }."""
    body = (
        f"We think you've recently considered {suggestion['name']} ({surnames(suggestion['authors'])}). "
        f"The {suggestion['edition']} edition is available in {suggestion['format']}!"
    )
    return {"email": address, "subject": SUBJECT, "body": body}


def surnames(authors) -> str:
    """The first word of each author's name, joined with commas: "Fowler Martin" becomes "Fowler"."""
    firsts = []
    for author in authors:
        parts = author.strip().split()
        firsts.append(parts[0] if parts else "")
    return ", ".join(firsts)
