from ingest.hashing import content_sha256, semantic_sha256

VOL = ("datesyncNPD",)


def test_volatile_column_ignored():
    a = b"fldName,datesyncNPD\nTROLL,27.08.2026\n"
    b = b"fldName,datesyncNPD\nTROLL,28.08.2026\n"
    assert content_sha256(a) != content_sha256(b)
    assert semantic_sha256(a, VOL) == semantic_sha256(b, VOL)


def test_case_insensitive_match():
    # The source spells it DatesyncNPD in 3 tables and datesyncNPD in 2.
    a = b"fldName,DatesyncNPD\nTROLL,27.08.2026\n"
    b = b"fldName,DatesyncNPD\nTROLL,28.08.2026\n"
    assert semantic_sha256(a, VOL) == semantic_sha256(b, VOL)


def test_real_change_still_detected():
    a = b"fldName,datesyncNPD\nTROLL,28.08.2026\n"
    b = b"fldName,datesyncNPD\nSNORRE,28.08.2026\n"
    assert semantic_sha256(a, VOL) != semantic_sha256(b, VOL)


def test_falls_back_to_byte_hash_when_no_volatile_column():
    body = b"prfInformationCarrier,prfYear\nTROLL,2025\n"
    assert semantic_sha256(body, VOL) == content_sha256(body)


def test_bom_does_not_defeat_column_matching():
    a = "﻿fldName,datesyncNPD\nTROLL,27.08.2026\n".encode()
    b = "﻿fldName,datesyncNPD\nTROLL,28.08.2026\n".encode()
    assert semantic_sha256(a, VOL) == semantic_sha256(b, VOL)
