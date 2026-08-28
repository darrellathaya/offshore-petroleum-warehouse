"""Two hashes per fetch, because one is not enough for this source.

Verified 2026-08-28: five of six FactPages tables carry a `datesyncNPD` column
whose value is the CURRENT DATE, identical on every row:

    company_reserves          DatesyncNPD  417 rows, 1 distinct value: 28.08.2026
    field_description         DatesyncNPD  710 rows, 1 distinct
    field_licensee_hst        DatesyncNPD  10090 rows, 1 distinct
    field_operator_hst        datesyncNPD  580 rows, 1 distinct
    wellbore_development_all  datesyncNPD  6252 rows, 1 distinct
    field_production_monthly  (absent)

Note the two spellings of the same column - matching must be case-insensitive.

So the raw bytes of those tables change every single day regardless of whether
any datum changed. Deduplicating on the byte hash would store ~5.8 MB/day
forever (~2 GB/year) and make "did the source change?" unanswerable.

  content_sha256  - the exact bytes off the wire. Integrity and byte-identity.
  semantic_sha256 - the data with volatile columns removed. Change detection,
                    and the blob filename, so one file exists per distinct
                    DATASET STATE rather than per retrieval.

Rejected alternative: strip the column before storing. Rejected because the blob
must remain the unmodified evidence - if our idea of "volatile" is ever wrong,
we need the original to re-derive from.
"""

from __future__ import annotations

import csv
import hashlib
import io

DEFAULT_VOLATILE_COLUMNS = ("datesyncNPD",)
_UNIT = "\x1f"
_RECORD = "\x1e"


def content_sha256(body: bytes) -> str:
    return hashlib.sha256(body).hexdigest()


def semantic_sha256(body: bytes, volatile_columns: tuple[str, ...] = DEFAULT_VOLATILE_COLUMNS) -> str:
    """Hash the CSV with volatile columns dropped.

    Falls back to the byte hash if the body will not parse - a body we cannot
    interpret is still evidence, and a stable-but-crude key beats an exception.
    """
    drop = {c.lower() for c in volatile_columns}
    try:
        reader = csv.reader(io.StringIO(body.decode("utf-8-sig"), newline=""))
        header = next(reader)
    except (UnicodeDecodeError, StopIteration, csv.Error):
        return content_sha256(body)

    keep = [i for i, name in enumerate(header) if name.strip().lower() not in drop]
    if len(keep) == len(header):
        return content_sha256(body)          # nothing volatile: hashes coincide

    digest = hashlib.sha256()
    digest.update(_UNIT.join(header[i] for i in keep).encode("utf-8"))
    digest.update(_RECORD.encode("utf-8"))
    for row in reader:
        digest.update(_UNIT.join(row[i] if i < len(row) else "" for i in keep).encode("utf-8"))
        digest.update(_RECORD.encode("utf-8"))
    return digest.hexdigest()
