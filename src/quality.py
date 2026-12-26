
def reconcile_counts(raw_count, valid_df, rejected_df, duplicate_df):

    valid_count = valid_df.count()
    rejected_count = rejected_df.count()
    duplicate_count = duplicate_df.count()

    processed_count = valid_count + rejected_count + duplicate_count

    if raw_count != processed_count:
        raise ValueError(
            f"Count mismatch! Raw: {raw_count}, "
            f"Processed: {processed_count}"
        )

    return {
        "raw": raw_count,
        "valid": valid_count,
        "rejected": rejected_count,
        "duplicates": duplicate_count
    }
