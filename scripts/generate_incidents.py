"""Write synthetic streaming-app reliability incidents (all data is made up)."""
import csv
import random
from datetime import datetime, timedelta, timezone
from pathlib import Path

END = datetime(2026, 12, 23, tzinfo=timezone.utc)
DAYS = 90
OUT = Path(__file__).resolve().parents[1] / "incident_management_app" / "fixtures" / "incidents.csv"
# The story: a bad Android TV release two weeks before END causes a spike in playback failures.
SPIKE_START = END - timedelta(days=14)
SPIKE_DAYS = 4

PLATFORMS = {"Android TV": 15, "iOS": 22, "Android": 24, "Web": 20, "Roku": 11, "Fire TV": 8}
REGIONS = {"NA": 45, "EU": 25, "LATAM": 15, "APAC": 15}
# issue_type: (weight, owning service, title)
ISSUES = {
    "playback_failure": (30, "playback-api", "Videos fail to start"),
    "buffering": (25, "cdn", "Rebuffering above threshold"),
    "login_failure": (15, "auth", "Users cannot sign in"),
    "app_crash": (15, "client-app", "Crash rate above threshold"),
    "subtitle_audio": (10, "media-pipeline", "Subtitles or audio out of sync"),
    "payment_failure": (5, "billing", "Subscription payments failing"),
}
# severity: (weight, median affected users)
SEVERITIES = {"SEV1": (5, 40000), "SEV2": (15, 8000), "SEV3": (35, 1200), "SEV4": (45, 150)}


def pick(rng, weights):
    return rng.choices(list(weights), list(weights.values()))[0]


def status_for(rng, age):
    if age < timedelta(days=2):
        return pick(rng, {"open": 70, "acknowledged": 30})
    if age < timedelta(days=7):
        return pick(rng, {"acknowledged": 30, "resolved": 70})
    return "resolved"


def incident(rng, detected_at, platform=None, issue=None, severity=None):
    platform = platform or pick(rng, PLATFORMS)
    issue = issue or pick(rng, {k: v[0] for k, v in ISSUES.items()})
    severity = severity or pick(rng, {k: v[0] for k, v in SEVERITIES.items()})
    region = pick(rng, REGIONS)
    _, service, title = ISSUES[issue]
    users = max(1, round(SEVERITIES[severity][1] * rng.lognormvariate(0, 0.6)))
    return {
        "title": f"{title} on {platform} ({region})",
        "description": f"Monitoring on {service} flagged {issue.replace('_', ' ')} for about {users:,} users.",
        "service": service,
        "platform": platform,
        "region": region,
        "issue_type": issue,
        "severity": severity,
        "detected_at": detected_at.strftime("%Y-%m-%dT%H:%M:%SZ"),
        "affected_users": users,
    }


def generate(seed=42, baseline=450, spike=80):
    rng = random.Random(seed)
    rows = [incident(rng, END - timedelta(seconds=rng.randrange(1, DAYS * 86400))) for _ in range(baseline)]
    rows += [
        incident(
            rng,
            SPIKE_START + timedelta(seconds=rng.randrange(SPIKE_DAYS * 86400)),
            platform="Android TV",
            issue="playback_failure",
            severity=pick(rng, {"SEV1": 20, "SEV2": 40, "SEV3": 40}),
        )
        for _ in range(spike)
    ]
    rows.sort(key=lambda r: r["detected_at"])
    # Assigned after sorting so the other columns do not depend on the status draws.
    for r in rows:
        r["status"] = status_for(rng, END - datetime.fromisoformat(r["detected_at"].replace("Z", "+00:00")))
    return [{"incident_id": f"INC-{i:05d}", **r} for i, r in enumerate(rows, 1)]


if __name__ == "__main__":
    rows = generate()
    assert rows == generate(), "same seed must give the same data"
    assert len({r["incident_id"] for r in rows}) == len(rows)
    recent = (END - timedelta(days=7)).strftime("%Y-%m-%dT%H:%M:%SZ")
    assert {r["status"] for r in rows} == {"open", "acknowledged", "resolved"}
    assert all(r["status"] == "resolved" for r in rows if r["detected_at"] < recent)
    OUT.parent.mkdir(parents=True, exist_ok=True)
    with OUT.open("w", newline="") as f:
        writer = csv.DictWriter(f, fieldnames=rows[0])
        writer.writeheader()
        writer.writerows(rows)
    print(f"Wrote {len(rows)} incidents to {OUT}")
