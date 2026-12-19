import config


def test_load_without_file_returns_empty(tmp_path, monkeypatch):
    monkeypatch.setattr(config, "_CONFIG_FILE", tmp_path / "missing.json")
    assert config.load() == {}


def test_save_and_load_roundtrip(tmp_path, monkeypatch):
    monkeypatch.setattr(config, "_CONFIG_DIR", tmp_path / "cfg")
    monkeypatch.setattr(config, "_CONFIG_FILE", tmp_path / "cfg" / "config.json")
    data = {"data_folder": "/daten", "db_drives": {"a.db": "S:"}}
    config.save(data)
    assert config.load() == data


def test_corrupt_file_returns_empty(tmp_path, monkeypatch):
    f = tmp_path / "config.json"
    f.write_text("{kaputt")
    monkeypatch.setattr(config, "_CONFIG_FILE", f)
    assert config.load() == {}
