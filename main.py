#!/usr/bin/env python3
"""ClinicalTrials.gov v2 Biotech & Pharma Sponsor Contact Leads Scraper (Apify PPE Actor)."""
import asyncio
import json
import sys
from datetime import datetime, timezone
import httpx


def parse_study(st: dict) -> dict:
    ps = st.get("protocolSection") or {}
    ident = ps.get("identificationModule") or {}
    stat = ps.get("statusModule") or {}
    spons = ps.get("sponsorCollaboratorsModule") or {}
    design = ps.get("designModule") or {}
    conds = ps.get("conditionsModule") or {}
    arms = ps.get("armsInterventionsModule") or {}
    cloc = ps.get("contactsLocationsModule") or {}

    lead = spons.get("leadSponsor") or {}
    collabs = [c.get("name") for c in (spons.get("collaborators") or []) if c.get("name")]

    central = cloc.get("centralContacts") or []
    overall_officials = [
        {"name": o.get("name"), "role": o.get("role"), "affiliation": o.get("affiliation")}
        for o in (cloc.get("overallOfficials") or [])
        if o.get("name")
    ]

    # Collect site contacts if central contacts lack an email
    site_contacts = []
    locations = cloc.get("locations") or []
    countries = sorted({loc.get("country") for loc in locations if loc.get("country")})
    for loc in locations:
        for sc in loc.get("contacts") or []:
            if sc.get("email") or sc.get("phone"):
                site_contacts.append({
                    "name": sc.get("name"),
                    "role": sc.get("role"),
                    "email": sc.get("email"),
                    "phone": sc.get("phone"),
                    "facility": loc.get("facility"),
                    "city": loc.get("city"),
                    "country": loc.get("country"),
                })

    all_contacts = [
        {
            "name": c.get("name"),
            "role": c.get("role"),
            "email": c.get("email"),
            "phone": c.get("phone"),
            "source": "central",
        }
        for c in central
    ] + [{**sc, "source": "site"} for sc in site_contacts[:5]]

    email_contact = next((c for c in all_contacts if c.get("email")), all_contacts[0] if all_contacts else {})
    nct_id = ident.get("nctId", "")
    interventions = [
        f"{iv.get('type', 'OTHER')}: {iv.get('name')}"
        for iv in (arms.get("interventions") or [])
        if iv.get("name")
    ]

    return {
        "nct_id": nct_id,
        "brief_title": ident.get("briefTitle"),
        "official_title": ident.get("officialTitle"),
        "organization_name": (ident.get("organization") or {}).get("fullName"),
        "overall_status": stat.get("overallStatus"),
        "start_date": (stat.get("startDateStruct") or {}).get("date"),
        "primary_completion_date": (stat.get("primaryCompletionDateStruct") or {}).get("date"),
        "last_update_posted": (stat.get("lastUpdatePostDateStruct") or {}).get("date"),
        "study_type": design.get("studyType"),
        "phases": design.get("phases") or [],
        "enrollment_count": int((design.get("enrollmentInfo") or {}).get("count") or 0),
        "lead_sponsor_name": lead.get("name"),
        "lead_sponsor_class": lead.get("class"),
        "collaborators": collabs,
        "conditions": conds.get("conditions") or [],
        "keywords": conds.get("keywords") or [],
        "interventions": interventions,
        "primary_contact_name": email_contact.get("name"),
        "primary_contact_role": email_contact.get("role"),
        "primary_contact_email": email_contact.get("email"),
        "primary_contact_phone": email_contact.get("phone"),
        "contacts": all_contacts[:8],
        "principal_investigators": overall_officials[:5],
        "site_count": len(locations),
        "countries": countries,
        "study_url": f"https://clinicaltrials.gov/study/{nct_id}" if nct_id else None,
        "scraped_at": datetime.now(timezone.utc).isoformat(),
    }


async def run_scraper(inp: dict) -> list[dict]:
    query = str(inp.get("searchQuery") or "").strip()
    statuses = [str(s).strip().upper() for s in (inp.get("statuses") or ["RECRUITING", "NOT_YET_RECRUITING"]) if str(s).strip()]
    only_ind = bool(inp.get("onlyIndustrySponsors", True))
    req_email = bool(inp.get("requireDirectEmail", True))
    max_items = int(inp.get("maxItems") or 50)

    out = []
    page_token = None
    max_pages = 30

    async with httpx.AsyncClient(follow_redirects=True, timeout=25.0, headers={"User-Agent": "ClinicalTrialsBiotechLeads/1.0"}) as client:
        for _ in range(max_pages):
            if len(out) >= max_items:
                break
            params = {
                "pageSize": 100,
                "sort": "LastUpdatePostDate:desc",
            }
            if query:
                params["query.term"] = query
            if statuses:
                params["filter.overallStatus"] = ",".join(statuses)
            if only_ind:
                params["query.spons"] = ""
                params["aggFilters"] = "funderType:industry"
            if page_token:
                params["pageToken"] = page_token

            # Clean empty query.spons if unused
            params.pop("query.spons", None)
            r = await client.get("https://clinicaltrials.gov/api/v2/studies", params=params)
            if r.status_code == 400 and "aggFilters" in params:
                params.pop("aggFilters", None)
                r = await client.get("https://clinicaltrials.gov/api/v2/studies", params=params)
            r.raise_for_status()
            data = r.json()
            studies = data.get("studies") or []
            if not studies:
                break

            for st in studies:
                rec = parse_study(st)
                if only_ind and rec["lead_sponsor_class"] != "INDUSTRY":
                    continue
                if req_email and not rec["primary_contact_email"]:
                    continue
                out.append(rec)
                if len(out) >= max_items:
                    break

            page_token = data.get("nextPageToken")
            if not page_token:
                break

    return out[:max_items]


async def main():
    try:
        from apify import Actor
        async with Actor:
            inp = await Actor.get_input() or {}
            rows = await run_scraper(inp)
            for row in rows:
                await Actor.push_data(row)
                try:
                    cr = await Actor.charge(event_name="trial_lead_scraped", count=1)
                    if getattr(cr, "event_charge_limit_reached", False):
                        break
                except Exception:
                    pass
            Actor.log.info(f"Extracted {len(rows)} clinical trial & biotech sponsor lead records.")
    except ImportError:
        inp = json.loads(sys.argv[1]) if len(sys.argv) > 1 else {"searchQuery": "oncology", "onlyIndustrySponsors": True, "requireDirectEmail": True, "maxItems": 4}
        print(json.dumps(await run_scraper(inp), indent=2))


if __name__ == "__main__":
    asyncio.run(main())
