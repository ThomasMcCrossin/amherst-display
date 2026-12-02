import json

import pytest

from clip_review import packet


def test_interrupted_packet_rebuild_keeps_original_frames(tmp_path, monkeypatch):
    incident = {
        "id": "01_goal_p1_8-06", "kind": "goal", "class": "goal", "period": 1, "time_elapsed": "8:06",
        "video_time": 200, "engine_in": 170, "engine_out": 215, "engine_source": "clips_manifest",
        "rows": [], "match": {},
    }
    game = {"name": "Example", "date": "2026-11-21", "game_id": "5122", "home": "Rams", "away": "Wildcats",
            "scorebug_alert": False}
    monkeypatch.setattr(packet.frames, "extract", lambda video, *args: video.name)

    def write_sheets(source, anchor, dest, name, *, precise=False):
        file = dest / f"{name}.jpg"
        file.write_text(source)
        if source == "new.mp4":
            raise RuntimeError("interrupted after writing a new sheet")
        return [{"path": str(file), "from": -35, "to": 10, "frames": 20}]

    monkeypatch.setattr(packet.frames, "make_sheets", write_sheets)
    path = packet.build_packet(incident, game, tmp_path / "old.mp4", 400, tmp_path, [incident], "old-sha")
    descriptor = path / "incident.json"
    before = descriptor.read_bytes()
    original = path / json.loads(before)["coarse_sheets"][0]["path"]
    assert original.read_text() == "old.mp4"
    with pytest.raises(RuntimeError, match="interrupted"):
        packet.build_packet(incident, game, tmp_path / "new.mp4", 400, tmp_path, [incident], "new-sha")
    assert descriptor.read_bytes() == before
    assert original.read_text() == "old.mp4"
    packet.build_packet(incident, game, tmp_path / "old.mp4", 400, tmp_path, [incident], "old-sha")
    assert descriptor.read_bytes() == before
