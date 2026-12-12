"""
Fabric user data function: the only thing that touches the database.

Deployed as a Fabric *User data functions* item in the workspace that owns the
target database, NOT from this repo. This file is the source of record for what
is deployed there, kept beside the visual that calls it.

Payload the visual sends:

    {
      "target":    "reservation_notes",     # a key of TARGETS, not a table name
      "keyColumn": "phone_number",          # report field name for the key
      "rows": [ { "key": "9876543210",
                  "author": "someone@thepodhotel.com",   # optional, advisory
                  "changes": [ {"column": "user_comment",
                                "kind": "text",
                                "value": "late checkout"} ] } ],
      "client":   {"visual": "techietipsSmartTable", "version": "2.4.0.0"}
    }

**This function is the only gate.** The caller is a service principal whose
secret lives in the report definition, so anyone who can read the report can
call this function directly with a payload of their choosing. Everything below
therefore assumes the payload is hostile: the table, the key column and every
writable column come from TARGETS, never from the request, and every value is
passed as a parameter, so the payload cannot shape the statement.

`author` is whatever the report supplied (typically a USERPRINCIPALNAME()
measure). Fine as an audit trail, worth nothing against someone deliberately
lying, which is why it is stored beside the service principal's own identity
rather than instead of it.
"""

from datetime import datetime, date

import fabric.functions as fn

udf = fn.UserDataFunctions()

# ---------------------------------------------------------------- targets
#
# One entry per thing the Smart Table may write. `columns` maps the field name
# as it appears in the REPORT to the real column name. Adding a line here is
# what makes a column writable; removing it is what stops it.
TARGETS = {
    "reservation_notes": {
        "schema": "dbo",
        "table": "hotel_booking",
        "key_column": "Phone Number",   # the real column
        "key_field": "phone-number",    # what the report calls it
        "columns": {
            "user_comment": "user_comment",
        },
        # Written on every touched row; omit either if the table has no such
        # column.
        "author_column": "updated_by",
        "timestamp_column": "updated_at",
    }
}

MAX_ROWS = 500


def _norm(name: str) -> str:
    """
    Loose match for the report-side names.

    "User Comments", "user_comment" and "USER COMMENTS" are the same field as
    far as this function is concerned: a rename in the semantic model, or a
    Title override in the visual's format pane, should not become a failed
    write. Only the names the CALLER supplies are matched this way - `table`,
    `key_column` and the column names on the right of the map are used
    verbatim, so nothing about where the write lands becomes fuzzy.
    """
    return "".join(ch for ch in str(name).lower() if ch.isalnum())


def _writable_column(spec: dict, field: str):
    """The real column for a report field name, or None if it is not allowed."""
    wanted = _norm(field)
    for report_name, column in spec["columns"].items():
        if _norm(report_name) == wanted:
            return column
        # A report carrying the database's own spelling is just as valid.
        if _norm(column) == wanted:
            return column
    return None


def _coerce(kind: str, value):
    """The payload carries JSON scalars; the column wants a typed value."""
    if value is None or value == "":
        return None
    if kind == "number":
        return float(value) if isinstance(value, str) and "." in value else int(float(value))
    if kind == "date":
        if isinstance(value, (date, datetime)):
            return value
        # The visual sends a calendar day, never an instant, precisely so no
        # time zone can move it.
        return datetime.strptime(str(value)[:10], "%Y-%m-%d").date()
    return str(value)


@udf.connection(argName="database", alias="smarttablelogging")
@udf.function()
def smart_table_write_back(
    database: fn.FabricSqlConnection,
    target: str,
    keyColumn: str,
    rows: list
) -> dict:
    # `client` is the visual's name and version. Declared only so parameter
    # binding does not reject the payload for carrying a key the signature does
    # not know about; nothing is decided by it.
    spec = TARGETS.get(str(target))
    if spec is None:
        raise fn.UserThrownError(
            f'"{target}" is not a write-back target. Known: '
            + ", ".join(sorted(TARGETS)) + ".",
            {"target": target},
        )

    if _norm(keyColumn) not in (_norm(spec["key_field"]), _norm(spec["key_column"])):
        raise fn.UserThrownError(
            f'{target} is keyed on "{spec["key_field"]}", not "{keyColumn}".',
            {"target": target},
        )

    if not isinstance(rows, list) or not rows:
        return {"updated": 0}
    if len(rows) > MAX_ROWS:
        raise fn.UserThrownError(f"Too many rows in one write: {len(rows)}.", {"limit": MAX_ROWS})

    connection = database.connect()
    cursor = connection.cursor()
    updated = 0

    try:
        for row in rows:
            key = str(row.get("key", "")).strip()
            if not key:
                continue

            assignments = []
            values = []
            for change in row.get("changes", []):
                field = str(change.get("column", ""))
                column = _writable_column(spec, field)
                if column is None:
                    raise fn.UserThrownError(
                        f'"{field}" is not writable on {target}. Writable: '
                        + ", ".join(sorted(spec["columns"])) + ".",
                        {"target": target, "column": field},
                    )
                assignments.append(f"[{column}] = ?")
                values.append(_coerce(str(change.get("kind", "text")), change.get("value")))

            if not assignments:
                continue

            if spec.get("author_column"):
                assignments.append(f"[{spec['author_column']}] = ?")
                values.append(str(row.get("author") or "unknown")[:256])
            if spec.get("timestamp_column"):
                assignments.append(f"[{spec['timestamp_column']}] = SYSUTCDATETIME()")

            statement = (
                f"UPDATE [{spec['schema']}].[{spec['table']}] "
                f"SET {', '.join(assignments)} "
                f"WHERE [{spec['key_column']}] = ?"
            )
            values.append(key)
            cursor.execute(statement, tuple(values))

            # A key that matches nothing is a bad write, not a no-op: the row
            # the reader edited is not the row the database holds.
            if cursor.rowcount == 0:
                raise fn.UserThrownError(
                    f"No row in {target} has the key {key}.", {"key": key}
                )
            updated += cursor.rowcount

        connection.commit()
    except Exception:
        connection.rollback()
        raise
    finally:
        cursor.close()
        connection.close()

    return {"updated": updated}
