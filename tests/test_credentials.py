import pytest

from bibfusion import credentials


@pytest.mark.skipif(not credentials.AVAILABLE, reason="Windows only")
def test_save_load_and_delete(monkeypatch):
    # Another name, so the test never touches the key of the user
    monkeypatch.setattr(credentials, "TARGET", "BibFusion/pytest")
    credentials.delete()
    assert credentials.load() == ""
    try:
        credentials.save("first")
        credentials.save("second-\u00f1")
        assert credentials.load() == "second-\u00f1"
    finally:
        credentials.delete()
    assert credentials.load() == ""
    credentials.delete()


def test_other_systems_do_not_save(monkeypatch):
    monkeypatch.setattr(credentials, "AVAILABLE", False)
    assert credentials.load() == ""
    credentials.delete()
