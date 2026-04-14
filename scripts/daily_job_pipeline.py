#!/usr/bin/env python3
"""Daily US C2C/C2H job pipeline refresh.

Scrapes recent jobs from vendor-heavy sources, filters to the last 72 hours,
scores opportunities, and publishes Markdown + JSON reports.
"""

from __future__ import annotations

import argparse
import html
import json
import re
import time
from collections import Counter, defaultdict
from dataclasses import dataclass, asdict
from datetime import datetime, timedelta, timezone
from pathlib import Path
from typing import Iterable
from urllib.parse import quote_plus

import requests


UTC = timezone.utc

USER_AGENT = (
    "Mozilla/5.0 (X11; Linux x86_64) AppleWebKit/537.36 "
    "(KHTML, like Gecko) Chrome/124.0.0.0 Safari/537.36"
)

REQUEST_TIMEOUT = 30
MAX_DESC_CHARS = 1200

ROLE_KEYWORDS = [
    "java",
    "spring boot",
    "spring",
    "microservices",
    "rest",
    "api",
    "backend",
    "full stack",
    "cloud",
    "distributed",
    "kafka",
    "aws",
    "docker",
    "kubernetes",
    "react",
    "angular",
    "node",
    "sql",
    "mongodb",
    "oracle",
    "ci/cd",
    "jenkins",
    "oauth",
    "jwt",
    "python",
    "fastapi",
    "langchain",
    "rag",
]

VENDOR_STRENGTH = {
    "apex systems": 22,
    "teksystems": 21,
    "robert half": 21,
    "kforce": 21,
    "randstad": 21,
    "insight global": 20,
    "akkodis": 20,
    "modis": 20,
    "judge": 19,
    "brooksource": 19,
    "beacon hill": 19,
    "eliassen": 18,
    "dexian": 18,
    "collabera": 18,
    "experis": 18,
    "ntt data": 17,
    "soft hq": 16,
    "salem infotech": 16,
    "newwave technologies": 16,
    "syda": 16,
    "net2source": 17,
    "appzlogic": 16,
    "vbsoft": 16,
    "vbeyond": 16,
    "hanit": 16,
}

KNOWN_VENDOR_CONTACTS = [
    ("Apex Systems", "https://www.apexsystems.com/careers"),
    ("Kforce", "https://www.kforce.com/find-work/search-jobs/"),
    ("Randstad", "https://www.randstadusa.com/jobs/"),
    ("Akkodis", "https://www.akkodis.com/en-us/careers/jobs/"),
    ("TEKsystems", "https://careers.teksystems.com/us/en/search-results"),
    ("Robert Half", "https://www.roberthalf.com/us/en/jobs"),
    ("Insight Global", "https://insightglobal.com/jobs/find_a_job"),
    ("Judge Group", "https://www.judge.com/contact-us/"),
    ("Beacon Hill", "https://beaconhillstaffing.com/meet-your-recruiters"),
    ("Brooksource", "https://jobs.brooksource.com/jobs/job-search/"),
]


@dataclass
class JobLead:
    title: str
    employment_type: str
    location: str
    work_type: str
    client_name: str
    vendor_company: str
    source: str
    apply_link: str
    date_posted: str
    date_posted_iso: str
    job_id: str
    description: str
    skills: str
    experience_required: str
    rate: str
    recruiter_name: str
    recruiter_contact: str
    match_score: int
    opportunity_score: int
    why_relevant: str


def parse_args() -> argparse.Namespace:
    parser = argparse.ArgumentParser(description="Generate daily 72-hour job pipeline.")
    parser.add_argument(
        "--output-dir",
        default="reports",
        help="Directory for generated report files.",
    )
    parser.add_argument(
        "--max-jobs",
        type=int,
        default=300,
        help="Maximum number of jobs to evaluate before filtering.",
    )
    return parser.parse_args()


def now_utc() -> datetime:
    return datetime.now(UTC)


def http_session() -> requests.Session:
    session = requests.Session()
    session.headers.update(
        {
            "User-Agent": USER_AGENT,
            "Accept-Language": "en-US,en;q=0.9",
        }
    )
    return session


def clean_text(value: str) -> str:
    if not value:
        return ""
    value = html.unescape(value)
    value = re.sub(r"<[^>]+>", " ", value)
    value = re.sub(r"\s+", " ", value).strip()
    return value


def truncate(value: str, limit: int = MAX_DESC_CHARS) -> str:
    if len(value) <= limit:
        return value
    return value[: limit - 3].rstrip() + "..."


def parse_datetime(value: str) -> datetime | None:
    if not value:
        return None
    raw = value.strip()
    try:
        if raw.endswith("Z"):
            raw = raw.replace("Z", "+00:00")
        dt = datetime.fromisoformat(raw)
        if dt.tzinfo is None:
            dt = dt.replace(tzinfo=UTC)
        return dt.astimezone(UTC)
    except ValueError:
        pass
    for fmt in ("%Y-%m-%d", "%Y/%m/%d"):
        try:
            return datetime.strptime(raw, fmt).replace(tzinfo=UTC)
        except ValueError:
            continue
    return None


def fmt_dt(dt: datetime | None) -> tuple[str, str]:
    if not dt:
        return "", ""
    return dt.strftime("%Y-%m-%d"), dt.isoformat()


def extract_script_jsonld(html_text: str) -> list[dict]:
    blocks = re.findall(
        r'<script[^>]+type=["\']application/ld\+json["\'][^>]*>(.*?)</script>',
        html_text,
        flags=re.IGNORECASE | re.DOTALL,
    )
    items: list[dict] = []
    for block in blocks:
        chunk = block.strip()
        if not chunk:
            continue
        try:
            parsed = json.loads(chunk)
        except json.JSONDecodeError:
            continue
        if isinstance(parsed, list):
            for entry in parsed:
                if isinstance(entry, dict):
                    items.append(entry)
        elif isinstance(parsed, dict):
            items.append(parsed)
    return items


def find_jobposting(payloads: Iterable[dict]) -> dict | None:
    for payload in payloads:
        ptype = payload.get("@type", "")
        if isinstance(ptype, list):
            if "JobPosting" in ptype:
                return payload
        elif ptype == "JobPosting":
            return payload
    return None


def posted_from_relative_text(page_html: str, ref: datetime) -> datetime | None:
    lower = page_html.lower()
    if "posted today" in lower:
        return ref
    m = re.search(r"posted\s+(\d+)\s+(hour|hours|day|days)\s+ago", lower)
    if not m:
        return None
    qty = int(m.group(1))
    unit = m.group(2)
    if "day" in unit:
        return ref - timedelta(days=qty)
    return ref - timedelta(hours=qty)


def infer_work_type(text: str) -> str:
    lower = text.lower()
    if "hybrid" in lower:
        return "Hybrid"
    if "remote" in lower:
        return "Remote"
    if "onsite" in lower or "on-site" in lower or "on site" in lower:
        return "Onsite"
    return ""


def infer_employment_type(text: str, json_type: str | list | None) -> str:
    tags: list[str] = []
    lower = text.lower()
    if "contract to hire" in lower or "contract-to-hire" in lower or "temp to perm" in lower:
        tags.append("C2H")
    if "corp to corp" in lower or "c2c" in lower:
        tags.append("C2C")
    if "contract w2" in lower or "w2" in lower:
        tags.append("W2 Contract")
    if isinstance(json_type, str) and json_type.strip():
        tags.append(json_type.strip())
    if isinstance(json_type, list):
        tags.extend([str(v).strip() for v in json_type if str(v).strip()])
    deduped = []
    seen = set()
    for tag in tags:
        t = tag.lower()
        if t in seen:
            continue
        seen.add(t)
        deduped.append(tag)
    return ", ".join(deduped)


def extract_location_from_jobposting(jobposting: dict) -> str:
    location = jobposting.get("jobLocation")
    if isinstance(location, list):
        location = location[0] if location else {}
    if isinstance(location, dict):
        address = location.get("address")
        if isinstance(address, dict):
            parts = [
                address.get("addressLocality", ""),
                address.get("addressRegion", ""),
                address.get("addressCountry", ""),
            ]
            rendered = ", ".join([p for p in parts if p])
            if rendered:
                return rendered
    region = jobposting.get("jobLocationType")
    if region and "TELECOMMUTE" in str(region):
        return "United States"
    return ""


def extract_rate(jobposting: dict) -> str:
    salary = jobposting.get("baseSalary")
    if not isinstance(salary, dict):
        return ""
    value = salary.get("value")
    if isinstance(value, dict):
        vmin = value.get("minValue")
        vmax = value.get("maxValue")
        currency = value.get("currency", "USD")
        unit = value.get("unitText", "")
        if vmin and vmax:
            return f"{currency} {vmin}-{vmax} {unit}".strip()
        if vmin:
            return f"{currency} {vmin} {unit}".strip()
    return ""


def extract_skills(description: str) -> str:
    text = description.lower()
    hits = [kw for kw in ROLE_KEYWORDS if kw in text]
    return ", ".join(hits[:12])


def vendor_score(vendor: str) -> int:
    lower = vendor.lower()
    for key, value in VENDOR_STRENGTH.items():
        if key in lower:
            return value
    return 12


def compute_match_score(title: str, description: str) -> int:
    title_l = title.lower()
    text_l = f"{title} {description}".lower()
    hits = sum(1 for kw in ROLE_KEYWORDS if kw in text_l)
    seniority_bonus = 0
    for token in ("senior", "lead", "principal", "architect"):
        if token in title_l:
            seniority_bonus += 4
    core_bonus = 8 if "java" in title_l else 0
    score = 42 + (hits * 3) + seniority_bonus + core_bonus
    return max(0, min(100, score))


def compute_opportunity_score(job: JobLead, posted_dt: datetime | None, ref: datetime) -> int:
    recency = 0
    if posted_dt:
        age_h = (ref - posted_dt).total_seconds() / 3600
        if age_h <= 6:
            recency = 32
        elif age_h <= 24:
            recency = 27
        elif age_h <= 48:
            recency = 20
        elif age_h <= 72:
            recency = 14
    detail = 9 if len(job.description) > 400 else 5
    contact = 8 if (job.recruiter_name or job.recruiter_contact) else 3
    score = int((job.match_score * 0.52) + recency + vendor_score(job.vendor_company) + detail + contact)
    return max(0, min(100, score))


def build_relevance_reason(job: JobLead, posted_dt: datetime | None, ref: datetime) -> str:
    reason_parts = []
    if posted_dt:
        age_h = int((ref - posted_dt).total_seconds() // 3600)
        reason_parts.append(f"Fresh posting ({age_h}h old)")
    if job.employment_type:
        reason_parts.append(f"Type signal: {job.employment_type}")
    if job.skills:
        top = ", ".join(job.skills.split(", ")[:4])
        reason_parts.append(f"Core stack overlap: {top}")
    return "; ".join(reason_parts)


def dice_search_urls() -> list[str]:
    terms = [
        "Java Developer contract C2C",
        "Java Spring Boot contract",
        "Backend Java Developer contract to hire",
        "Full Stack Java contract",
        "Java microservices Kafka AWS contract",
    ]
    urls = []
    for term in terms:
        q = quote_plus(term)
        urls.append(f"https://www.dice.com/jobs?q={q}&location=United+States")
    return urls


def randstad_search_urls() -> list[str]:
    return [
        "https://www.randstadusa.com/jobs/q-java-developer-contract/",
        "https://www.randstadusa.com/jobs/q-sr-java-developer-contract/",
        "https://www.randstadusa.com/jobs/q-full-stack-java-contract/",
    ]


def extract_dice_job_links(page_html: str) -> list[str]:
    links = set(re.findall(r"https://www\.dice\.com/job-detail/[0-9a-f\-]+", page_html))
    return sorted(links)


def extract_randstad_links(page_html: str) -> list[str]:
    links = set(
        re.findall(
            r"https://www\.randstadusa\.com/jobs/4/\d+/[a-z0-9\-]+/?",
            page_html,
            flags=re.IGNORECASE,
        )
    )
    return sorted(links)


def scrape_dice_jobs(session: requests.Session, limit: int, ref: datetime) -> list[tuple[JobLead, datetime | None]]:
    collected_urls: set[str] = set()
    for url in dice_search_urls():
        try:
            html_text = session.get(url, timeout=REQUEST_TIMEOUT).text
        except requests.RequestException:
            continue
        for link in extract_dice_job_links(html_text):
            collected_urls.add(link)
        if len(collected_urls) >= limit:
            break
        time.sleep(0.15)

    leads: list[tuple[JobLead, datetime | None]] = []
    for url in sorted(collected_urls)[:limit]:
        try:
            html_text = session.get(url, timeout=REQUEST_TIMEOUT).text
        except requests.RequestException:
            continue

        jobposting = find_jobposting(extract_script_jsonld(html_text))
        if not jobposting:
            continue

        title = clean_text(str(jobposting.get("title", "")))
        description = truncate(clean_text(str(jobposting.get("description", ""))))
        posted_dt = parse_datetime(str(jobposting.get("datePosted", ""))) or posted_from_relative_text(
            html_text, ref
        )
        date_posted, date_posted_iso = fmt_dt(posted_dt)
        vendor = ""
        org = jobposting.get("hiringOrganization")
        if isinstance(org, dict):
            vendor = clean_text(str(org.get("name", "")))

        location = extract_location_from_jobposting(jobposting)
        if not location:
            # Fallback from visible text near title.
            mloc = re.search(r"</h1>.*?<span>([^<]+)</span>", html_text, flags=re.DOTALL)
            if mloc:
                location = clean_text(mloc.group(1))

        text_blob = f"{title} {description} {html_text[:12000]}"
        employment = infer_employment_type(text_blob, jobposting.get("employmentType"))
        work_type = infer_work_type(text_blob)
        rate = extract_rate(jobposting)
        skills = extract_skills(description)
        job_id = url.rsplit("/", 1)[-1]

        lead = JobLead(
            title=title,
            employment_type=employment,
            location=location,
            work_type=work_type,
            client_name="",
            vendor_company=vendor or "Unknown",
            source="Dice",
            apply_link=url,
            date_posted=date_posted,
            date_posted_iso=date_posted_iso,
            job_id=job_id,
            description=description,
            skills=skills,
            experience_required="",
            rate=rate,
            recruiter_name="",
            recruiter_contact="",
            match_score=0,
            opportunity_score=0,
            why_relevant="",
        )
        if looks_relevant(lead):
            leads.append((lead, posted_dt))
        time.sleep(0.15)
    return leads


def scrape_randstad_jobs(session: requests.Session, limit: int, ref: datetime) -> list[tuple[JobLead, datetime | None]]:
    collected_urls: set[str] = set()
    for url in randstad_search_urls():
        try:
            html_text = session.get(url, timeout=REQUEST_TIMEOUT).text
        except requests.RequestException:
            continue
        for link in extract_randstad_links(html_text):
            collected_urls.add(link)
        if len(collected_urls) >= limit:
            break
        time.sleep(0.15)

    leads: list[tuple[JobLead, datetime | None]] = []
    for url in sorted(collected_urls)[:limit]:
        try:
            html_text = session.get(url, timeout=REQUEST_TIMEOUT).text
        except requests.RequestException:
            continue

        jobposting = find_jobposting(extract_script_jsonld(html_text))
        if not jobposting:
            continue

        title = clean_text(str(jobposting.get("title", "")))
        description = truncate(clean_text(str(jobposting.get("description", ""))))
        posted_dt = parse_datetime(str(jobposting.get("datePosted", ""))) or posted_from_relative_text(
            html_text, ref
        )
        date_posted, date_posted_iso = fmt_dt(posted_dt)
        location = extract_location_from_jobposting(jobposting)
        vendor = "Randstad"

        job_id = ""
        m = re.search(r"/jobs/4/(\d+)/", url)
        if m:
            job_id = m.group(1)

        text_blob = f"{title} {description} {html_text[:12000]}"
        employment = infer_employment_type(text_blob, jobposting.get("employmentType") or "Contract")
        work_type = infer_work_type(text_blob)
        rate = extract_rate(jobposting)
        skills = extract_skills(description)

        lead = JobLead(
            title=title,
            employment_type=employment,
            location=location,
            work_type=work_type,
            client_name="",
            vendor_company=vendor,
            source="Randstad",
            apply_link=url,
            date_posted=date_posted,
            date_posted_iso=date_posted_iso,
            job_id=job_id,
            description=description,
            skills=skills,
            experience_required="",
            rate=rate,
            recruiter_name="",
            recruiter_contact="",
            match_score=0,
            opportunity_score=0,
            why_relevant="",
        )
        if looks_relevant(lead):
            leads.append((lead, posted_dt))
        time.sleep(0.15)
    return leads


def looks_relevant(job: JobLead) -> bool:
    text = f"{job.title} {job.description}".lower()
    backend_signals = [
        "backend",
        "api",
        "microservice",
        "cloud",
        "distributed",
        "spring",
        "java",
    ]
    return any(signal in text for signal in backend_signals)


def within_last_72h(posted_dt: datetime | None, ref: datetime) -> bool:
    if not posted_dt:
        return False
    return posted_dt >= (ref - timedelta(hours=72))


def dedupe_jobs(leads: list[tuple[JobLead, datetime | None]]) -> list[tuple[JobLead, datetime | None]]:
    seen: set[str] = set()
    deduped: list[tuple[JobLead, datetime | None]] = []
    for lead, dt in leads:
        key = lead.apply_link.strip().lower()
        if key in seen:
            continue
        seen.add(key)
        deduped.append((lead, dt))
    return deduped


def score_jobs(leads: list[tuple[JobLead, datetime | None]], ref: datetime) -> list[JobLead]:
    scored: list[JobLead] = []
    for lead, posted_dt in leads:
        lead.match_score = compute_match_score(lead.title, lead.description)
        lead.opportunity_score = compute_opportunity_score(lead, posted_dt, ref)
        lead.why_relevant = build_relevance_reason(lead, posted_dt, ref)
        scored.append(lead)
    scored.sort(key=lambda j: (j.opportunity_score, j.date_posted_iso), reverse=True)
    return scored


def markdown_table(rows: list[list[str]], headers: list[str]) -> str:
    lines = []
    lines.append("| " + " | ".join(headers) + " |")
    lines.append("|" + "|".join(["---"] * len(headers)) + "|")
    for row in rows:
        safe = [str(cell).replace("\n", " ").strip() for cell in row]
        lines.append("| " + " | ".join(safe) + " |")
    return "\n".join(lines)


def build_report(jobs: list[JobLead], generated_at: datetime) -> str:
    top25 = jobs[:25]
    lines: list[str] = []
    lines.append(f"# Daily US C2C/C2H Job Pipeline\n")
    lines.append(f"_Generated: {generated_at.isoformat()}_")
    lines.append("")
    lines.append("Filter: **Last 72 hours only**, direct apply links only.")
    lines.append("")

    lines.append("## SECTION 1: Top 25 Recent Jobs")
    rows = []
    for idx, job in enumerate(top25, start=1):
        rows.append(
            [
                str(idx),
                str(job.match_score),
                str(job.opportunity_score),
                job.title,
                job.employment_type,
                job.location,
                job.work_type,
                job.date_posted or "",
                job.vendor_company,
                f"[Apply]({job.apply_link})",
                job.why_relevant,
            ]
        )
    lines.append(
        markdown_table(
            rows,
            [
                "Rank",
                "Match",
                "Opp",
                "Title",
                "Type",
                "Location",
                "Work",
                "Date Posted",
                "Vendor",
                "Apply",
                "Why Relevant",
            ],
        )
    )
    lines.append("")

    lines.append("## SECTION 2: Full Job Table")
    full_rows = []
    for job in jobs:
        full_rows.append(
            [
                job.job_id,
                job.title,
                job.employment_type,
                job.location,
                job.work_type,
                job.vendor_company,
                job.source,
                f"[Apply]({job.apply_link})",
                job.date_posted,
                job.rate,
                truncate(job.skills, 120),
            ]
        )
    lines.append(
        markdown_table(
            full_rows,
            [
                "Job ID",
                "Title",
                "Type",
                "Location",
                "Work",
                "Vendor",
                "Source",
                "Apply Link",
                "Date Posted",
                "Rate",
                "Skills",
            ],
        )
    )
    lines.append("")

    lines.append("## SECTION 3: Vendor/Recruiter Contacts")
    contact_rows = [[name, f"[Link]({url})"] for name, url in KNOWN_VENDOR_CONTACTS]
    lines.append(markdown_table(contact_rows, ["Vendor", "Contact"]))
    lines.append("")

    lines.append("## SECTION 4: Vendor-Based Job Clusters")
    by_vendor: dict[str, list[JobLead]] = defaultdict(list)
    for job in jobs:
        by_vendor[job.vendor_company].append(job)
    for vendor, entries in sorted(by_vendor.items(), key=lambda kv: len(kv[1]), reverse=True):
        lines.append(f"### {vendor} ({len(entries)} jobs)")
        for entry in entries[:8]:
            lines.append(
                f"- {entry.title} | {entry.date_posted} | [Apply]({entry.apply_link})"
            )
        lines.append("")

    lines.append("## SECTION 5: Submission Pack")
    lines.append(
        "- **Fit summary:** Senior Java Full Stack Engineer (10+ years), strong in Spring Boot microservices, Kafka, AWS/Azure, Docker/Kubernetes, and API modernization."
    )
    lines.append(
        "- **Keywords:** Java 17, Spring Boot 3, Microservices, REST APIs, Kafka, AWS, Azure, Docker, Kubernetes, CI/CD, OAuth2/JWT."
    )
    lines.append(
        "- **Recruiter email template:** Immediate C2C/C2H availability, 10+ years Java/Spring Boot, ready to interview this week."
    )
    lines.append("")

    lines.append("## SECTION 6: DAILY ACTION PLAN")
    lines.append("### Jobs to apply today")
    for job in top25[:10]:
        lines.append(f"- {job.title} ({job.vendor_company}) - [Apply]({job.apply_link})")
    lines.append("")

    vendor_counts = Counter(job.vendor_company for job in jobs)
    lines.append("### Most active vendors in last 3 days")
    for vendor, count in vendor_counts.most_common(10):
        lines.append(f"- {vendor}: {count}")
    lines.append("")

    lines.append("## SECTION 7: DAILY VENDOR OUTREACH LIST")
    active_vendors = [vendor for vendor, _ in vendor_counts.most_common(15)]
    for vendor in active_vendors:
        lines.append(
            f"- **{vendor}:** Hi team, I am immediately available for C2C/C2H Java backend/full-stack roles. Please share active openings."
        )
    lines.append("")
    return "\n".join(lines)


def save_outputs(output_dir: Path, jobs: list[JobLead], report_md: str, generated_at: datetime) -> None:
    output_dir.mkdir(parents=True, exist_ok=True)
    date_tag = generated_at.strftime("%Y-%m-%d")

    latest_json = output_dir / "latest_jobs.json"
    dated_json = output_dir / f"jobs_{date_tag}.json"
    payload = [asdict(job) for job in jobs]
    latest_json.write_text(json.dumps(payload, indent=2), encoding="utf-8")
    dated_json.write_text(json.dumps(payload, indent=2), encoding="utf-8")

    latest_md = output_dir / "latest_report.md"
    dated_md = output_dir / f"report_{date_tag}.md"
    latest_md.write_text(report_md, encoding="utf-8")
    dated_md.write_text(report_md, encoding="utf-8")

    # Keep dated history bounded so the repository does not grow unbounded.
    retention_cutoff = generated_at.date() - timedelta(days=45)
    for pattern in ("jobs_*.json", "report_*.md"):
        for file_path in output_dir.glob(pattern):
            stem = file_path.stem
            date_part = stem.split("_")[-1]
            try:
                file_date = datetime.strptime(date_part, "%Y-%m-%d").date()
            except ValueError:
                continue
            if file_date < retention_cutoff:
                file_path.unlink(missing_ok=True)


def main() -> None:
    args = parse_args()
    generated_at = now_utc()
    session = http_session()

    raw: list[tuple[JobLead, datetime | None]] = []
    raw.extend(scrape_dice_jobs(session, limit=max(50, args.max_jobs // 2), ref=generated_at))
    raw.extend(scrape_randstad_jobs(session, limit=max(50, args.max_jobs // 2), ref=generated_at))

    deduped = dedupe_jobs(raw)
    recent = [(lead, dt) for lead, dt in deduped if within_last_72h(dt, generated_at)]
    scored = score_jobs(recent, generated_at)

    report = build_report(scored, generated_at)
    save_outputs(Path(args.output_dir), scored, report, generated_at)

    print(f"Generated {len(scored)} jobs within last 72 hours.")
    print(f"Report: {Path(args.output_dir) / 'latest_report.md'}")


if __name__ == "__main__":
    main()
