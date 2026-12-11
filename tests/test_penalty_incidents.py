import json
from pathlib import Path

import pytest
from PIL import Image

import penalty_incidents as pi


def _key(p):
    return (p["period"], p["secs"])


def test_same_stoppage_penalties_cluster_and_lone_minor_stays_minor():
    pens = [
        {"period": 1, "secs": 100, "inf": "Roughing - Minor", "min": 2},
        {"period": 1, "secs": 100, "inf": "Roughing - Minor", "min": 2},
        {"period": 1, "secs": 104, "inf": "Slashing - Minor", "min": 2},  # within tolerance: chains in
        {"period": 1, "secs": 300, "inf": "Hooking - Minor", "min": 2},
        {"period": 2, "secs": 100, "inf": "Tripping - Minor", "min": 2},  # other period: never joined
    ]
    clusters = pi.cluster_by_stoppage(pens, _key)
    assert [len(c) for c in clusters] == [3, 1, 1]
    kinds = [pi.incident_kind([(p["inf"], p["min"]) for p in c]) for c in clusters]
    assert kinds == ["scrum", "minor", "minor"]


def test_consequential_penalties_and_fight_kind():
    assert pi.incident_kind([("Boarding - Major", 5)]) == "major"
    assert pi.incident_kind([("10 Minute Misconduct", 10)]) == "major"
    assert pi.incident_kind([("Game Misconduct", 10)]) == "major"
    assert pi.incident_kind([("Match Penalty", 5)]) == "major"
    assert pi.incident_kind([("Fighting - Major", 5), ("Fighting - Major", 5)]) == "fight"
    assert pi.incident_kind([("Hooking - Minor", 2)]) == "minor"
    assert pi.incident_kind([("Roughing - Minor", 2), ("Roughing - Minor", 2)]) == "scrum"
    assert pi.incident_kind([("Penalty Shot", 0)]) == "minor"  # legacy all-penalties cutter
    assert pi.incident_kind([("Match-Penalty", 0)]) == "minor"


def test_scrum_summary_lists_every_penalty():
    text = pi.scrum_summary([
        {"infraction": "Roughing - Minor", "player": "A"},
        {"infraction": "Slashing - Minor", "player": "B"},
        {"infraction": "10 Minute Misconduct", "player": "C"},
    ])
    assert text.startswith("3 penalties: ")
    assert "Slashing - Minor (B)" in text


def test_pipeline_makes_one_scrum_clip_for_penalties_at_one_stoppage(tmp_path: Path):
    import config
    from highlight_extractor.pipeline import HighlightPipeline

    class FakeVideoProcessor:
        duration = 10_000.0

        def create_highlight_clips(self, events, clips_dir: Path, before_seconds=8.0, after_seconds=6.0):
            clips_dir.mkdir(parents=True, exist_ok=True)
            created = []
            for idx, event in enumerate(events, 1):
                clip_path = clips_dir / f"{idx:02d}_{event['type']}.mp4"
                clip_path.write_bytes(b"0")
                created.append((event, clip_path))
            return created

    pipeline = HighlightPipeline(config=config, video_path=tmp_path / "dummy.mp4", video_processor=FakeVideoProcessor())
    game_dir = tmp_path / "game"
    pipeline.game_folders = {k: game_dir / v for k, v in (
        ("game_dir", ""), ("clips_dir", "clips"), ("data_dir", "data"), ("output_dir", "output"), ("logs_dir", "logs"))}
    for path in pipeline.game_folders.values():
        Path(path).mkdir(parents=True, exist_ok=True)
    pipeline.reel_mode = "goals_with_all_penalties"
    pipeline.matched_events = [{"type": "goal", "period": 2, "time": "6:30", "team": "Amherst Ramblers", "scorer": "A",
                                "assist1": "", "assist2": "", "video_time": 1000.0}]
    pipeline.video_timestamps = [
        {"video_time": 600.0, "period": 2, "game_time": "15:00", "game_time_seconds": 900},
        {"video_time": 1500.0, "period": 2, "game_time": "10:00", "game_time_seconds": 600},
    ]

    def pen(time, player, inf, minutes):
        return {"period": 2, "time": time, "team": "Amherst Ramblers", "player": {"name": player, "number": None},
                "infraction": inf, "minutes": minutes}

    pipeline.box_score = {"SiteKit": {"Gamesummary": {"penalties": [
        pen("5:00", "P1", "Roughing - Minor", 2),
        pen("5:00", "P2", "Roughing - Minor", 2),
        pen("5:00", "P3", "10 Minute Misconduct", 10),
        pen("10:00", "P4", "Tripping - Minor", 2),
    ]}}}
    pipeline._step6_create_clips(before_seconds=15.0, after_seconds=4.0)

    clips = json.loads((game_dir / "data" / "clips_manifest.json").read_text())["clips"]
    penalties = [c for c in clips if c["type"] == "penalty"]
    assert len(penalties) == 2  # the 3-penalty scrum is one clip, the lone minor another
    scrum, lone = penalties
    assert scrum["kind"] == "scrum" and scrum["penalty_count"] == 3
    assert [p["player"] for p in scrum["penalties"]] == ["P1", "P2", "P3"]
    assert scrum["infraction"].startswith("3 penalties: ")
    assert scrum["before_seconds"] == config.SCRUM_BEFORE_SECONDS and scrum["after_seconds"] == config.SCRUM_AFTER_SECONDS
    assert "kind" not in lone and lone["after_seconds"] == config.PENALTY_ALL_AFTER_SECONDS


def test_clip_review_groups_a_scrum_into_one_rough_stuff_incident(tmp_path: Path):
    from clip_review.apply import ROUGH_CLASSES
    from clip_review.incidents import build_incidents

    data = tmp_path / "data"
    data.mkdir()

    def pen(time, player, inf, minutes, vt):
        return {"type": "penalty", "period": 1, "time": time, "team": "T", "player": {"name": player},
                "infraction": inf, "minutes": minutes, "video_time": vt}

    (data / "matched_events.json").write_text(json.dumps([
        pen("08:43", "A", "Roughing - Minor", 2, 1000.0),
        pen("08:45", "B", "Roughing - Minor", 2, 1002.0),  # two seconds later: same stoppage
        pen("12:00", "C", "Hooking - Minor", 2, 1400.0),
    ]))
    incidents = build_incidents(tmp_path)
    assert [i["class"] for i in incidents] == ["scrum", "minor"]
    scrum = incidents[0]
    assert len(scrum["rows"]) == 2 and "scrum" in ROUGH_CLASSES
    assert (scrum["engine_in"], scrum["engine_out"]) == (970, 1045)


def write_penalties(game_dir, rows):
    data = game_dir / "data"
    data.mkdir()
    events = [
        {"type": "penalty", "period": period, "time": clock, "team": team,
         "player": player if isinstance(player, dict) else {"name": player},
         "infraction": infraction, "minutes": minutes, "video_time": video_time,
         "match_confidence": 0.87 if video_time is not None else None}
        for period, clock, team, player, infraction, minutes, video_time in rows
    ]
    (data / "matched_events.json").write_text(json.dumps(events))
    return data


@pytest.mark.parametrize(("is_elapsed", "clocks"), [
    (True, ["1:04", "1:00", "1:00", "1:00", "bad", "0:00"]),
    (False, ["8:56", "9:00", "9:00", "9:00", "bad", "10:00"]),
])
def test_review_groups_coincident_calls_without_mixing_periods_or_guessing_invalid_stamps(tmp_path, monkeypatch, is_elapsed, clocks):
    from clip_review import incidents

    monkeypatch.setattr(incidents.config, "BOX_SCORE_TIME_IS_ELAPSED", is_elapsed)
    data = write_penalties(tmp_path, [
        (4, clocks[0], "A", "B", "Fighting", 5, 1002),
        ("4", clocks[1], "H", "A", "Fighting", 5, None),
        (4, clocks[2], "H", "A", "Game Misconduct", 10, 1000),
        (3, clocks[3], "A", "C", "Roughing", 2, 300),
        (4, clocks[4], "H", "D", "Roughing", 2, 970),
        (4, clocks[5], "A", "E", "Roughing", 2, 971),
    ])
    (data / "game_metadata.json").write_text(json.dumps({"game_info": {"playoff": True}}))
    reviews = incidents.build_incidents(tmp_path)
    assert [(i["period"], i["class"], i["video_time"]) for i in reviews] == [
        (3, "minor", 300), (4, "minor", 970), (4, "minor", 971), (4, "fight", 1000),
    ]
    fight = reviews[-1]
    assert (fight["time_elapsed"], fight["time_remaining"]) == ("1:00", "9:00")
    assert [r["infraction"] for r in fight["rows"]] == ["Fighting", "Game Misconduct", "Fighting"]
    assert (fight["engine_in"], fight["engine_out"], fight["match"]["confidence"]) == (970, 1045, 0.87)


def test_wanted_packets_rank_notable_stoppages_and_cover_buildup_through_scrum(tmp_path, monkeypatch):
    from clip_review import packet

    data = write_penalties(tmp_path, [
        (1, "1:00", "H", "Al", "Delay of the Game", 2, 80),
        (1, "1:04", "A", "Bo", "Hooking", 2, 84),
        (1, "1:04", "A", "Bench", "Too Many Men - Major", 5, 84),  # noisy box-score label
        (1, "2:00", "H", {"name": "Al", "number": 17}, "Roughing", 2, 170),
        (1, "2:00", "H", " Al ", "Slashing", 2, 170),
        (1, "2:00", "H", {"number": "017"}, "Roughing", 2, 170),
        (1, "3:00", "H", "Al", "Roughing", 2, 300),
        (1, "3:04", "A", "Bo", "Roughing", 2, 304),
        (1, "4:00", "A", "Bo", "Delay of Game – Penalty Shot", 0, 500),
        (1, "5:00", "H", "Al", "Boarding", 5, 600),
        (1, "6:00", "A", "Bo", "Match-Penalty / Bench Minor", 0, 700),
        (1, "7:00", "H", "Al", "Misconduct", 10, 800),
        (1, "8:00", "A", "Bo", "Fighting", 5, 900),
        (1, "8:03", "H", "Al", "Roughing", 2, 903),
        (1, "8:30", "A", "Bo", "Hooking", 2, 910),
        (1, "8:34", "H", "Bench", "Too Many Men", 2, 914),
        (1, "8:38", "H", "Al", "Tripping", 2, 918),
    ])
    video = tmp_path / "video.mp4"
    video.write_bytes(b"video fixture")
    monkeypatch.setattr(packet, "video_duration", lambda _: 930)
    decodes = []

    def extract(source, start, end, step):
        decodes.append((source.name, start, end, step))
        return [(t, Image.new("RGB", (16, 9))) for t in (start, (start + end) / 2, end)]

    monkeypatch.setattr(packet.frames, "extract", extract)
    result = packet.build_packets(tmp_path, video, data / "packets", kinds={"wanted"})
    assert [(i["class"], i["time_elapsed"]) for i in result["selected"]] == [
        ("fight", "8:00"), ("major", "4:00"), ("major", "5:00"),
        ("major", "6:00"), ("major", "7:00"), ("scrum", "3:00"),
    ]
    assert [(i["class"], len(i["rows"])) for i in result["incidents"][:2]] == [("minor", 3), ("minor", 3)]
    assert [(i["class"], i["time_elapsed"], len(i["rows"])) for i in result["incidents"][-2:]] == [
        ("minor", "8:30", 2), ("minor", "8:38", 1),
    ]
    directory = result["packets"]["03_scrum_p1_3-00"]
    scrum = json.loads((directory / "incident.json").read_text())
    assert scrum["tv_proof_target"] == {"kind": "other", "evidence": "visible_incident"}
    assert scrum["engine_window"] == {"in_t": -30, "out_t": 45, "source": "review:scrum"}
    assert (scrum["time_elapsed"], scrum["time_remaining"]) == ("3:00", "17:00")
    assert ("video.mp4", 180, 420, 2) in decodes
    assert ("video.mp4", 294, 310, 0.5) in decodes
    for name, expected in [("coarse_sheets", (-120, 120)), ("whistle_focus_sheets", (-6, 10))]:
        sheet, = scrum[name]
        assert (sheet["from"], sheet["to"]) == expected
        assert (directory / sheet["path"]).is_file()
    fight_path = result["packets"]["08_fight_p1_8-00"]
    fight = json.loads((fight_path / "incident.json").read_text())
    assert fight["engine_window"]["out_t"] == 30
    decodes.clear()
    packet.build_packets(tmp_path, video, data / "packets", kinds={"wanted"})
    assert decodes == []


def test_game_tv_reel_uses_official_elapsed_clock_and_hashes_the_proven_cut(tmp_path, monkeypatch):
    import hashlib

    from clip_review import apply, incidents

    monkeypatch.setattr(incidents.config, "BOX_SCORE_TIME_IS_ELAPSED", False)
    write_penalties(tmp_path, [
        (1, "17:00", "H", "Al", "Roughing", 2, 300),
        (1, "16:58", "A", "Bo", "Fighting", 5, 302),
        (1, "16:00", "A", "Bench", "Too Many Men", 2, 400),
        (1, "16:00", "H", "Al", "Roughing", 2, 400),
        (1, "16:00", "A", "Bo", "Roughing", 2, 400),
        (1, "15:00", "A", "Bo", "Major", 5, 500),
        (1, "15:00", "A", "Bo", "Delay of Game / Penalty Shot", 0, 500),
    ])
    all_incidents = incidents.build_incidents(tmp_path)
    fight, scrum, shot = all_incidents
    verdict = {"decision": "keep", "event_visible": True, "confidence": 0.90,
               "visible_evidence": {"kind": "visible_incident", "identity": "Away #8", "t": 7},
               "evidence": [{"t": 7, "what": "Away #8 grapples with Home #17"}]}
    window = {"in_t": -30, "out_t": 45}
    result = {"source_sha256": "test-source", "engine_window": window, "final": dict(window, status="keep"),
              "verdict": verdict, "a1": {"agree": True, "visible_evidence_confirmed": True},
              "steps": [{"step": s, "valid": True} for s in ("r1", "a1")]}
    unproven = dict(result, a1={"agree": True, "visible_evidence_confirmed": False})
    video, out = tmp_path / "video.mp4", tmp_path / "review"
    overrides = apply.write_overrides(tmp_path, out, video, all_incidents,
                                     {fight["id"]: result, scrum["id"]: unproven, shot["id"]: unproven}, {})

    def cut(source, start, end, dest):
        dest.parent.mkdir(parents=True, exist_ok=True)
        dest.write_text(f"{source.name} {start:g} {end:g}")

    monkeypatch.setattr(apply, "cut_clip", cut)
    output = apply.apply_overrides(tmp_path, out, video, all_incidents, overrides, reel_mode="with-rough")
    proven_entry, unproven_entry, shot_entry = json.loads(Path(output["manifests"]["main"]).read_text())["clips"]
    assert (proven_entry["period"], proven_entry["time"], proven_entry["infraction"]) == (1, "3:00", "Fighting")
    assert proven_entry["tv_proof"] == {
        "id": "fight_p1_3-00", "kind": "other", "evidence": "visible_incident",
        "status": "proven", "confidence": 0.90, "escalated": False, "basis": "visual",
    }
    tv_clip = tmp_path / proven_entry["tv_clip_path"]
    assert tv_clip.read_bytes() == b"video.mp4 270 345"
    assert proven_entry["tv_clip_sha256"] == hashlib.sha256(tv_clip.read_bytes()).hexdigest()
    assert (unproven_entry["time"], unproven_entry["review_status"]) == ("4:00", "keep")
    assert unproven_entry["player"]["name"] == "Al"
    assert [row["player"] for row in unproven_entry["penalties"]] == ["Al", "Bo", "Bench"]
    assert "tv_clip_path" not in unproven_entry
    assert shot_entry["infraction"] == "Delay of Game / Penalty Shot"
