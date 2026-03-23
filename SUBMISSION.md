# RapidSales.ai — Revised AI Pipeline Architecture

**Candidate Submission**

---

## 1. Pipeline Architecture Design

### System Overview

The core problem is that every lead message (WhatsApp, Email, Voice) makes a fresh GPT-4o call. The revised architecture introduces three layers between the campaign system and the LLM providers: a **model router** (picks the cheapest adequate model per channel), a **cache layer** (eliminates redundant voice script generation), and an **async task queue** (decouples generation from delivery).

### Architecture Diagram

```
┌──────────────────────────────────────────────────────────────────┐
│                        CAMPAIGN SCHEDULER                        │
│                     (Celery Beat — cron jobs)                    │
│                                                                  │
│   9:00 AM → Day 1 WhatsApp batch                                │
│   9:00 AM → Day 2 Email batch                                   │
│  10:00 AM → Day 3 Voice batch (only leads with no response)     │
└──────────────────────┬───────────────────────────────────────────┘
                       │ enqueues per-lead tasks
                       ▼
┌──────────────────────────────────────────────────────────────────┐
│                     TASK QUEUE (Celery + Redis)                  │
│                                                                  │
│   ┌─────────────┐  ┌─────────────┐  ┌──────────────────┐       │
│   │  WhatsApp   │  │   Email     │  │  Voice Script    │       │
│   │  Worker     │  │   Worker    │  │  Worker          │       │
│   └──────┬──────┘  └──────┬──────┘  └────────┬─────────┘       │
└──────────┼────────────────┼──────────────────┼──────────────────┘
           │                │                  │
           ▼                ▼                  ▼
┌──────────────────────────────────────────────────────────────────┐
│                     LLM SERVICE LAYER                            │
│                                                                  │
│   Model Router:                                                  │
│   ┌─────────────────────────────────────────────────────┐       │
│   │ WhatsApp → GPT-4o-mini (short text, cheap)          │       │
│   │ Email    → Claude 3.5 Haiku (good writing, mid-cost)│       │
│   │ Voice    → Redis Cache → GPT-4o-mini (on miss only) │       │
│   └─────────────────────────────────────────────────────┘       │
│                                                                  │
│   Failure Chain:                                                 │
│   Primary Model → retry (2x, exponential backoff)                │
│     → Fallback Model → retry (2x)                                │
│       → Static Template (pre-written, always works)              │
│         → Skip + Alert (mark lead as "generation_failed")        │
│                                                                  │
│   Circuit Breaker (pybreaker):                                   │
│   If a model fails 5 times in 60s → auto-route to fallback      │
└──────────────────────┬───────────────────────────────────────────┘
                       │
        ┌──────────────┼──────────────┐
        ▼              ▼              ▼
┌─────────────┐ ┌────────────┐ ┌──────────────┐
│ Redis Cache │ │ PostgreSQL │ │ Prometheus   │
│             │ │            │ │ + Grafana    │
│ Voice script│ │ Campaigns  │ │              │
│ cache (24h  │ │ Leads      │ │ Metrics from │
│ TTL)        │ │ Generation │ │ every LLM    │
│             │ │ Audit Log  │ │ call         │
└─────────────┘ └────────────┘ └──────────────┘
```

### Data Flow — End to End (Voice Call Example)

1. Celery Beat fires `run_day3_voice` at 10:00 AM
2. Batch dispatcher queries DB: all leads where `email_status = sent` AND `voice_status = pending`
3. For each lead, enqueues a `generate_voice_script` Celery task
4. Worker picks up task, checks: did this lead already respond on Day 1/2? If yes → skip (save money)
5. Worker calls `VoiceScriptCache.get_personalized_script(industry, product_category, lead_info)`
6. Cache checks Redis for key `voice_script:healthcare:ehr_software:en_US:v1`
   - **Cache HIT** → return cached base script → replace `{lead_name}`, `{lead_company}`, `{lead_pain_point}` with actual values → done in ~5ms
   - **Cache MISS** → call GPT-4o-mini → store result in Redis with 24h TTL → then personalize
7. Personalized script saved to DB, dispatched to voice call provider
8. `GenerationLog` row written: model used, latency, cost, cache hit/miss, success/failure

### Async vs Sync Decisions

| Operation | Mode | Reasoning |
|-----------|------|-----------|
| WhatsApp generation | **Async** (Celery) | Batch job. No user waiting. Can process 200K leads over hours. |
| Email generation | **Async** (Celery) | Same — scheduled batch, no real-time requirement. |
| Voice base script generation | **Async** (Celery) | Pre-generated before call time. Stored in cache. |
| Voice script personalization | **Sync** (API call) | Called when call connects. Must be <500ms. But it's just string replacement on a cached template — no LLM call needed. |
| Webhook processing (delivery receipts) | **Async** (Celery) | Fire-and-forget status updates. |

**Why Celery + Redis over Kafka?** At 200 clients × 1,000 leads × 3 channels = ~600K tasks per cycle, Celery handles this comfortably. Kafka adds operational complexity (ZooKeeper, partitions, consumer groups) that a 3-person team doesn't need. If we grow to 2,000+ clients, we revisit.

---

## 2. Model Selection Per Channel (with Cost Math)

### Pricing Reference (2025)

| Model | Input (per 1M tokens) | Output (per 1M tokens) |
|-------|----------------------|----------------------|
| GPT-4o | $2.50 | $10.00 |
| GPT-4o-mini | $0.15 | $0.60 |
| Claude 3.5 Haiku | $0.80 | $4.00 |

### Token Usage (Measured)

| Channel | Prompt Tokens | Completion Tokens | Total |
|---------|--------------|-------------------|-------|
| WhatsApp | ~120 | ~80 | ~200 |
| Email | ~180 | ~300 | ~480 |
| Voice Script | ~200 | ~400 | ~600 |

### Channel-by-Channel Analysis

#### WhatsApp (Day 1)

- **Current model**: GPT-4o
- **Proposed model**: GPT-4o-mini
- **Why**: WhatsApp messages are 50–80 words. At this length, GPT-4o-mini produces nearly identical quality to GPT-4o. There's no complex reasoning involved — it's "insert lead name, mention their pain point, add a CTA." The quality difference is negligible for short-form personalized text.
- **Quality trade-off**: ~2-3% quality drop (occasionally slightly less creative phrasing). Unnoticeable to the lead receiving the message.
- **Cost per message**:
  - GPT-4o: (120 × $2.50 + 80 × $10.00) / 1M = **$0.001100**
  - GPT-4o-mini: (120 × $0.15 + 80 × $0.60) / 1M = **$0.000066**
- **Reduction**: 94% per message

#### Email (Day 2)

- **Current model**: GPT-4o
- **Proposed model**: Claude 3.5 Haiku
- **Why**: Emails are longer (150–200 words), need good structure (subject line, opening hook, body, CTA), and professional tone. Claude Haiku excels at structured business writing. GPT-4o-mini would work but occasionally produces less polished email structure. Haiku is a better quality/cost balance for this specific use case.
- **Quality trade-off**: Comparable to GPT-4o for business emails. Haiku's writing style is slightly more formal, which actually suits sales emails well.
- **Cost per message**:
  - GPT-4o: (180 × $2.50 + 300 × $10.00) / 1M = **$0.003450**
  - Claude Haiku: (180 × $0.80 + 300 × $4.00) / 1M = **$0.001344**
- **Reduction**: 61% per message

#### Voice Script (Day 3)

- **Current model**: GPT-4o (fresh generation for every single call)
- **Proposed model**: Cached base script + string replacement (no LLM call for 80% of leads)
- **Why**: This is the key insight. A voice script for "selling CRM software to healthcare companies" is 80% identical across all leads in that segment. Only the lead's name, company, and specific pain point change. So:
  1. Generate ONE base script per (industry, product_category) pair with GPT-4o-mini
  2. Cache it in Redis for 24 hours
  3. For each lead, replace `{lead_name}`, `{lead_company}`, `{lead_pain_point}` — this is string replacement, not an LLM call
  4. 200 clients across ~20 unique industry/product combos = only ~20 LLM calls needed to serve 120,000 voice scripts
- **Quality trade-off**: Same or better. Base scripts can be human-reviewed before going live. Personalization is deterministic (no LLM hallucination risk on the variable parts).
- **Cost per cycle**:
  - GPT-4o (current, no caching): 120,000 calls × $0.004500 = **$540.00**
  - GPT-4o-mini (with 80% cache hit): 24,000 calls × $0.000270 = **$6.48**
- **Reduction**: 98.8% on voice step
- **Latency improvement**: 4,200ms → ~5ms (cache hit) or ~800ms (cache miss)

### Total Cost Summary

| | WhatsApp | Email | Voice | Total |
|---|---------|-------|-------|-------|
| **Current (GPT-4o, no caching)** | $220.00 | $690.00 | $540.00 | **$1,450.00** |
| **Proposed (routing + caching)** | $13.20 | $268.80 | $6.48 | **$288.48** |
| **Reduction** | 94% | 61% | 98.8% | **80.1%** |

**If AI cost was 38% of revenue → it becomes ~7.5% of revenue.**

The remaining $288/cycle is dominated by email ($268.80). If we wanted to push further, we could switch email to GPT-4o-mini ($25.20/cycle, 98% total reduction) — but the quality drop on longer-form email is more noticeable, so I'd recommend testing that with A/B metrics before committing.

---

## 3. Failure Handling & Fallbacks

### Failure Chain (Every LLM Call)

```
Primary Model (e.g., GPT-4o-mini)
    │ fails (timeout / 5xx / rate limit)
    ▼
Retry with exponential backoff (max 2 retries: 1s, 2s)
    │ still fails
    ▼
Circuit breaker check: if >5 failures in 60s → breaker trips
    │
    ▼
Fallback Model (e.g., Claude Haiku)
    │ fails
    ▼
Retry fallback (max 2 retries)
    │ still fails
    ▼
Static Template Fallback (pre-written, stored in code)
    │ — uses lead name + company, generic but functional
    ▼
If even template fails (shouldn't happen) → Skip + Alert
    │ — mark lead as "generation_failed" in DB
    │ — alert fires to on-call engineer
```

### Fallback Model Mapping

| Channel | Primary | Fallback | Why this pairing |
|---------|---------|----------|-----------------|
| WhatsApp | GPT-4o-mini (OpenAI) | Claude Haiku (Anthropic) | Different providers = independent failure domains |
| Email | Claude Haiku (Anthropic) | GPT-4o-mini (OpenAI) | Cross-provider redundancy |
| Voice | GPT-4o-mini (OpenAI) | Claude Haiku (Anthropic) | Same logic |

### Voice-Specific Graceful Degradation

Voice has an extra safety net: if personalization fails entirely, the cached base script (with `{lead_name}` placeholders) can still be used by the voice system with a generic greeting. It's less personalized but the call still happens.

### Celery Task Resilience

- `task_acks_late = True` — task isn't acknowledged until it completes (survives worker crashes)
- `task_reject_on_worker_lost = True` — requeues task if worker dies mid-execution
- Max 3 retries per task with 120s delay between retries
- Every failure is logged to `GenerationLog` table with error details

---

## 4. Observability Setup

### What to Log at Each Stage

| Stage | Log Fields | Why |
|-------|-----------|-----|
| Task enqueued | `{task_id, lead_id, channel, campaign_id, timestamp}` | Trace a lead through the pipeline |
| Cache check | `{task_id, cache_key, hit_or_miss}` | Debug cache effectiveness |
| LLM request sent | `{task_id, model, prompt_tokens, channel}` | Track which model was called |
| LLM response received | `{task_id, model, completion_tokens, latency_ms, cost_usd}` | Cost and performance tracking |
| LLM failure | `{task_id, model, error_type, error_msg, retry_count, will_fallback}` | Debug failures without guessing |
| Fallback used | `{task_id, primary_model, fallback_model, reason}` | Know when degraded mode is active |
| Message delivered | `{task_id, channel, delivery_status, provider_message_id}` | End-to-end confirmation |

All logs are structured JSON with a `task_id` that traces a single lead's journey from enqueue to delivery.

### Alert Conditions

| Alert | Condition | Severity | What On-Call Does |
|-------|-----------|----------|-------------------|
| LLM Failure Rate High | >5% failure rate over 5 min | **Critical** | Check provider status page. Circuit breaker should have tripped — verify fallback is active via `llm_fallbacks_total` metric. |
| All Models Down | Zero successful LLM calls for 5 min | **Page** | Check OpenAI + Anthropic status pages. Template fallback should be active — verify leads aren't getting empty messages. |
| Voice Script Latency High | p95 > 1.5s over 5 min | **Warning** | Check cache hit rate. If low, cache may have been flushed or version bumped. Check Redis memory for eviction. |
| LLM Cost Spike | Spend is 2x the 24h average for 30 min | **Warning** | Check if a large campaign was launched (expected). If not, look for retry storms — tasks hitting max_retries repeatedly. |
| Cache Hit Rate Low | <50% over 1 hour | **Warning** | Check if `script_version` was bumped recently (intentional). Check Redis `INFO memory` for eviction policy triggers. |
| Celery Queue Backlog | >10,000 pending tasks for 10 min | **Warning** | Scale up Celery workers. Check if LLM latency is causing slow task completion. |

### 5-Metric AI System Health Dashboard

These are the 5 panels I'd put on the Grafana dashboard for the on-call engineer:

**1. LLM Latency (p50 / p95 / p99)** — broken down by model and channel, 5-minute rolling window.
- Tells you: "Is the AI responding fast enough?" Voice p95 should be <500ms. If it spikes, check cache.

**2. Cost Per Hour (USD)** — `rate(llm_cost_usd_total[1h])`, broken down by model.
- Tells you: "Are we spending what we expect?" Flat line = normal. Spike = either a big campaign or a problem.

**3. Failure Rate (%)** — `errors / (errors + successes)` per model, 5-minute window.
- Tells you: "Is anything broken right now?" Should be <1%. If >5%, alert fires.

**4. Cache Hit Rate (%)** — `hits / (hits + misses)` for voice scripts, hourly.
- Tells you: "Is caching actually working?" Should be >75%. Drop means cache was invalidated or Redis is evicting.

**5. Throughput** — messages generated per minute, per channel, with Celery queue depth overlaid.
- Tells you: "Are we keeping up with demand?" If throughput drops but queue grows, workers are falling behind.

---

## 5. BONUS — Voice Script Caching Implementation

### Design Decisions

- **Cache key**: `voice_script:{industry}:{product_category}:{locale}:v{version}`
- **TTL**: 24 hours for base scripts (scripts don't change mid-campaign)
- **Invalidation**: Version bump stored in Redis (not in-memory — survives deploys and works across multiple API instances)
- **Fallback on LLM failure**: Static template with placeholders — generic but functional
- **Personalization**: String replacement, not a second LLM call — this is what makes it fast

### Code

```python
import time
import logging

import redis
from prometheus_client import Counter, Histogram

logger = logging.getLogger("voice_script_cache")

CACHE_HIT = Counter("voice_cache_hits_total", "Cache hits", ["industry"])
CACHE_MISS = Counter("voice_cache_misses_total", "Cache misses", ["industry"])
LLM_LATENCY = Histogram("voice_llm_latency_seconds", "LLM generation latency", ["model"])
LLM_ERRORS = Counter("voice_llm_errors_total", "LLM call failures", ["model", "error_type"])

BASE_SCRIPT_TTL = 86400  # 24 hours
PERSONALIZED_TTL = 3600  # 1 hour


def _cache_key(industry: str, product_category: str, locale: str = "en_US", version: int = 1) -> str:
    return f"voice_script:{industry}:{product_category}:{locale}:v{version}"


def _personalized_key(base_key: str, lead_id: str) -> str:
    return f"{base_key}:lead:{lead_id}"


class VoiceScriptCache:
    VERSION_KEY = "voice_script:global_version"

    def __init__(self, redis_url: str = "redis://localhost:6379/0", llm_client=None):
        self.redis = redis.from_url(redis_url, decode_responses=True)
        self.llm = llm_client

    @property
    def script_version(self) -> int:
        """Stored in Redis, not in-memory — shared across all API instances."""
        v = self.redis.get(self.VERSION_KEY)
        return int(v) if v else 1

    @script_version.setter
    def script_version(self, value: int):
        self.redis.set(self.VERSION_KEY, value)

    def get_base_script(self, industry: str, product_category: str, client_product_desc: str) -> str:
        """Get or generate a base voice script for an (industry, product) pair."""
        key = _cache_key(industry, product_category, version=self.script_version)
        cached = self.redis.get(key)

        if cached:
            CACHE_HIT.labels(industry=industry).inc()
            logger.info("cache_hit", extra={"key": key})
            return cached

        CACHE_MISS.labels(industry=industry).inc()
        script = self._generate_base_script(industry, product_category, client_product_desc)
        self.redis.setex(key, BASE_SCRIPT_TTL, script)
        return script

    def get_personalized_script(
        self, industry: str, product_category: str, client_product_desc: str,
        lead_id: str, lead_name: str, lead_company: str, lead_pain_point: str,
    ) -> str:
        """Full pipeline: base script (cached) + personalization (string replacement)."""
        base = self.get_base_script(industry, product_category, client_product_desc)

        p_key = _personalized_key(
            _cache_key(industry, product_category, version=self.script_version), lead_id
        )
        cached = self.redis.get(p_key)
        if cached:
            return cached

        personalized = self._personalize(base, lead_name, lead_company, lead_pain_point)
        self.redis.setex(p_key, PERSONALIZED_TTL, personalized)
        return personalized

    def invalidate(self, industry: str, product_category: str) -> None:
        """Invalidate by bumping version. Old keys expire naturally via TTL."""
        self.script_version += 1
        logger.info("cache_invalidated", extra={
            "industry": industry, "product_category": product_category,
            "new_version": self.script_version,
        })

    def flush_key(self, industry: str, product_category: str) -> int:
        """Hard delete — for immediate invalidation when needed."""
        pattern = f"voice_script:{industry}:{product_category}:*"
        keys = self.redis.keys(pattern)
        if keys:
            return self.redis.delete(*keys)
        return 0

    def _generate_base_script(self, industry: str, product_category: str, product_desc: str) -> str:
        prompt = (
            f"Generate a professional voice call script for selling {product_desc} "
            f"to {industry} companies in the {product_category} space.\n"
            f"Use placeholders: {{lead_name}}, {{lead_company}}, {{lead_pain_point}}.\n"
            f"Keep it under 200 words, conversational tone."
        )
        return self._call_llm(prompt, fallback=self._template_fallback(industry, product_category))

    def _personalize(self, base_script: str, name: str, company: str, pain_point: str) -> str:
        return (
            base_script
            .replace("{lead_name}", name)
            .replace("{lead_company}", company)
            .replace("{lead_pain_point}", pain_point)
        )

    def _call_llm(self, prompt: str, fallback: str, model: str = "gpt-4o-mini") -> str:
        start = time.monotonic()
        try:
            result = self.llm.generate(prompt)
            LLM_LATENCY.labels(model=model).observe(time.monotonic() - start)
            return result
        except Exception as e:
            LLM_ERRORS.labels(model=model, error_type=type(e).__name__).inc()
            logger.error("llm_failed", extra={"model": model, "error": str(e)})
            return fallback

    @staticmethod
    def _template_fallback(industry: str, product_category: str) -> str:
        return (
            f"Hi {{lead_name}}, this is a quick call from our team. "
            f"We help {industry} companies with {product_category} solutions. "
            f"I noticed {{lead_company}} might benefit — do you have 2 minutes?"
        )
```

### How It Works in Practice

```
Lead: Alice at MedCorp (healthcare, ehr_software)

1. Check Redis for key "voice_script:healthcare:ehr_software:en_US:v1"
2. MISS → Call GPT-4o-mini → generates:
   "Hi {lead_name}, I'm calling because {lead_company} is in the healthcare
    space and we've helped similar companies solve {lead_pain_point}..."
3. Store in Redis (TTL: 24h)
4. Replace placeholders:
   "Hi Alice, I'm calling because MedCorp is in the healthcare space
    and we've helped similar companies solve slow patient intake..."
5. Return in ~800ms (LLM call)

Next lead: Bob at HealthFirst (same industry/product)

1. Check Redis for key "voice_script:healthcare:ehr_software:en_US:v1"
2. HIT → return cached base script
3. Replace placeholders with Bob's info
4. Return in ~5ms (no LLM call)
```

---

## Summary

| Problem | Solution | Result |
|---------|----------|--------|
| GPT-4o for everything | Route to cheapest adequate model per channel | 80% cost reduction |
| 4.2s voice latency | Redis cache + string replacement personalization | 4,200ms → 5ms (cache hit) |
| No observability | Prometheus metrics + 6 actionable alerts + 5-metric dashboard | Real-time visibility |
| No failure handling | Retry → fallback model → template → skip+alert | Zero silent failures |
| 38% of revenue on AI | All of the above | **→ ~7.5% of revenue** |

All of this is implementable by a team of 3 engineers in ~4 weeks. The tech stack (Python, FastAPI, Celery, Redis, PostgreSQL, Prometheus) is standard — no exotic dependencies, no vendor lock-in beyond the LLM providers themselves.
