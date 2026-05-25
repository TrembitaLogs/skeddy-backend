import secrets


def generate_six_digit_code() -> str:
    """Generate a random 6-digit numeric code (100000-999999).

    Brute-force resistance comes from the per-code attempt limit and
    exponential backoff in the verification flow, not from code length.
    """
    return str(secrets.randbelow(900_000) + 100_000)
