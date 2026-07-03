import streamlit as st
import boto3
import json
import re
from groq import Groq

# ── Page config ──────────────────────────────────────────────────────────────
st.set_page_config(
    page_title="ESG Intelligence Dashboard",
    page_icon="🌿",
    layout="wide",
    initial_sidebar_state="expanded",
)

# ── Custom CSS ────────────────────────────────────────────────────────────────
st.markdown("""
<style>
    @import url('https://fonts.googleapis.com/css2?family=DM+Serif+Display&family=DM+Sans:wght@300;400;500&display=swap');
    html, body, [class*="css"] { font-family: 'DM Sans', sans-serif; background-color: #0f1117; color: #e8e8e0; }
    h1, h2, h3 { font-family: 'DM Serif Display', serif; }
    .main, .stApp { background-color: #0f1117; }
    section[data-testid="stSidebar"] { background-color: #161b27; border-right: 1px solid #2a2f3e; }
    .esg-card { background: linear-gradient(135deg, #1a1f2e 0%, #161b27 100%); border: 1px solid #2a2f3e; border-radius: 12px; padding: 20px; margin: 10px 0; }
    .score-pill { display: inline-block; padding: 4px 14px; border-radius: 20px; font-size: 13px; font-weight: 500; margin: 3px; }
    .pill-e { background: #0d3320; color: #4ade80; border: 1px solid #4ade80; }
    .pill-s { background: #1a2a4a; color: #60a5fa; border: 1px solid #60a5fa; }
    .pill-g { background: #2d1a4a; color: #c084fc; border: 1px solid #c084fc; }
    .pill-neu { background: #2a2f3e; color: #94a3b8; border: 1px solid #94a3b8; }
    .metric-box { background: #1a1f2e; border: 1px solid #2a2f3e; border-radius: 10px; padding: 16px; text-align: center; }
    .metric-value { font-size: 32px; font-weight: 700; }
    .metric-label { font-size: 12px; color: #64748b; margin-top: 4px; }
    .article-chip { background: #1e2535; border: 1px solid #2a2f3e; border-radius: 8px; padding: 10px 14px; margin: 6px 0; font-size: 13px; color: #94a3b8; }
    .chat-bubble-user { background: #1a2a4a; border-radius: 12px 12px 2px 12px; padding: 12px 16px; margin: 8px 0; border: 1px solid #2a4a7a; }
    .chat-bubble-ai { background: #1a1f2e; border-radius: 12px 12px 12px 2px; padding: 12px 16px; margin: 8px 0; border: 1px solid #2a2f3e; }
    .stTextInput input, .stTextArea textarea { background: #1a1f2e !important; border: 1px solid #2a2f3e !important; color: #e8e8e0 !important; border-radius: 8px !important; }
    hr { border-color: #2a2f3e; }
    .token-bar { background: #1a1f2e; border: 1px solid #2a2f3e; border-radius: 8px; padding: 10px 14px; font-size: 12px; color: #64748b; margin-top: 8px; }
</style>
""", unsafe_allow_html=True)

# ── Config ────────────────────────────────────────────────────────────────────
BUCKET_NAME = "guardianapis3bucket"
ESG_PREFIX = "esg_companies_sorted/"
GROQ_MODEL = "llama-3.3-70b-versatile"

# ── Session state init ────────────────────────────────────────────────────────
if "total_tokens_used" not in st.session_state:
    st.session_state.total_tokens_used = 0
if "chat_history" not in st.session_state:
    st.session_state.chat_history = []

# ── Sidebar ───────────────────────────────────────────────────────────────────
with st.sidebar:
    st.markdown("## 🌿 ESG Intelligence")
    st.markdown("---")

    # API key input
    api_key = st.text_input(
        "Groq API Key",
        type="password",
        placeholder="gsk_...",
        help="Get your free key at console.groq.com/keys"
    )

    st.markdown("---")
    page = st.radio(
        "Navigation",
        ["📊 Company Analysis", "⚖️ Compare Companies", "💬 ESG Chat"],
        label_visibility="collapsed",
    )
    st.markdown("---")
    st.markdown("**Model:** LLaMA 3.3 70B (Groq)")
    st.markdown("**Source:** The Guardian API")

    # Token usage tracker
    st.markdown("---")
    st.markdown("**Token Usage**")
    used = st.session_state.total_tokens_used
    free_limit = 1_000_000
    pct = min(int((used / free_limit) * 100), 100)
    st.progress(pct / 100)
    st.markdown(f'<div class="token-bar">Used: {used:,} / {free_limit:,} free tokens ({pct}%)</div>', unsafe_allow_html=True)


# ── Guard: require API key ────────────────────────────────────────────────────
if not api_key:
    st.markdown("# 🌿 ESG Intelligence Dashboard")
    st.info("👈 Enter your Groq API key in the sidebar to get started. Get one free at [console.groq.com/keys](https://console.groq.com/keys)")
    st.stop()

# ── Groq client ───────────────────────────────────────────────────────────────
@st.cache_resource
def get_groq_client(key: str):
    return Groq(api_key=key)


def ask_groq(system_prompt: str, user_prompt: str) -> tuple[str, int]:
    """Call Groq API and return (response_text, tokens_used)."""
    try:
        client = get_groq_client(api_key)
        response = client.chat.completions.create(
            model=GROQ_MODEL,
            messages=[
                {"role": "system", "content": system_prompt},
                {"role": "user", "content": user_prompt},
            ],
            temperature=0.2,  # low temp for consistent structured outputs
            max_tokens=2048,
        )
        text = response.choices[0].message.content
        tokens = response.usage.total_tokens if response.usage else 0
        return text, tokens
    except Exception as e:
        return f"⚠️ Groq error: {e}", 0


# ── S3 helpers ────────────────────────────────────────────────────────────────
@st.cache_resource
def get_s3_client():
    return boto3.client("s3")


@st.cache_data(ttl=300)
def list_companies():
    s3 = get_s3_client()
    paginator = s3.get_paginator("list_objects_v2")
    pages = paginator.paginate(Bucket=BUCKET_NAME, Prefix=ESG_PREFIX, Delimiter="/")
    companies = []
    for page in pages:
        for prefix in page.get("CommonPrefixes", []):
            company = prefix["Prefix"].replace(ESG_PREFIX, "").rstrip("/")
            if company:
                companies.append(company)
    return sorted(companies)


@st.cache_data(ttl=300)
def load_company_articles(company: str) -> list[dict]:
    s3 = get_s3_client()
    prefix = f"{ESG_PREFIX}{company}/"
    paginator = s3.get_paginator("list_objects_v2")
    pages = paginator.paginate(Bucket=BUCKET_NAME, Prefix=prefix)

    articles = []
    seen_ids = set()

    for page in pages:
        for obj in page.get("Contents", []):
            key = obj["Key"]
            if not key.endswith(".json"):
                continue
            try:
                response = s3.get_object(Bucket=BUCKET_NAME, Key=key)
                article = json.loads(response["Body"].read())
                article_id = article.get("id") or key
                if article_id not in seen_ids:
                    seen_ids.add(article_id)
                    articles.append(article)
            except Exception as e:
                st.warning(f"Could not load {key}: {e}")
    return articles


def format_articles_for_prompt(articles: list[dict]) -> str:
    parts = []
    for i, a in enumerate(articles, 1):
        fields = a.get("fields", {})
        body = fields.get("bodyText", "").strip()[:2500]
        parts.append(
            f"--- Article {i} ---\n"
            f"Title: {a.get('webTitle', 'N/A')}\n"
            f"Date: {a.get('webPublicationDate', 'N/A')[:10]}\n"
            f"Section: {a.get('sectionName', 'N/A')}\n"
            f"Body: {body}"
        )
    return "\n\n".join(parts)


# ── ESG parsing helpers ───────────────────────────────────────────────────────
def extract_score(text: str, label: str) -> float:
    pattern = rf"{label}[\s:]*([0-9]+(?:\.[0-9]+)?)(?:/10)?"
    match = re.search(pattern, text, re.IGNORECASE)
    if match:
        return min(float(match.group(1)), 10.0)
    return 0.0


def extract_field(text: str, label: str) -> str:
    pattern = rf"{label}[\s:]*(.+?)(?=\n[A-Z_]{{3,}}[\s:]|\Z)"
    match = re.search(pattern, text, re.IGNORECASE | re.DOTALL)
    if match:
        return match.group(1).strip()
    return ""


def analyse_esg(company: str, articles: list[dict]) -> dict:
    context = format_articles_for_prompt(articles)

    system = (
        "You are a strict ESG analyst. Always respond ONLY in the exact structured format requested. "
        "Do not add commentary, preamble, or markdown. Fill every field with specific evidence from the articles."
    )

    prompt = f"""Analyse these {len(articles)} Guardian news articles about {company}.

Return your analysis in EXACTLY this format (no extra text, no markdown):

ENVIRONMENTAL_SCORE: [0-10]
SOCIAL_SCORE: [0-10]
GOVERNANCE_SCORE: [0-10]
SENTIMENT: [Positive or Negative or Neutral]
THEMES: [theme1, theme2, theme3]
SUMMARY: [3-4 sentences summarising {company}'s ESG position based on the articles]
RED_FLAGS: [key ESG concerns found in the articles]
POSITIVES: [key ESG positives found in the articles]

Articles:
{context}"""

    raw, tokens = ask_groq(system, prompt)
    st.session_state.total_tokens_used += tokens

    with st.expander("🔍 Raw LLM output (debug)", expanded=False):
        st.code(raw)

    sentiment_raw = extract_field(raw, "SENTIMENT").lower()
    if "positive" in sentiment_raw:
        sentiment = "Positive"
    elif "negative" in sentiment_raw:
        sentiment = "Negative"
    else:
        sentiment = "Neutral"

    return {
        "environmental_score": extract_score(raw, "ENVIRONMENTAL_SCORE"),
        "social_score": extract_score(raw, "SOCIAL_SCORE"),
        "governance_score": extract_score(raw, "GOVERNANCE_SCORE"),
        "sentiment": sentiment,
        "themes": [t.strip() for t in extract_field(raw, "THEMES").split(",") if t.strip()],
        "summary": extract_field(raw, "SUMMARY"),
        "red_flags": extract_field(raw, "RED_FLAGS"),
        "positives": extract_field(raw, "POSITIVES"),
        "tokens_used": tokens,
    }


# ── Sentiment color helper ────────────────────────────────────────────────────
def sentiment_color(s: str) -> str:
    return {"Positive": "#4ade80", "Negative": "#f87171", "Neutral": "#94a3b8"}.get(s, "#94a3b8")


# ════════════════════════════════════════════════════════════════════════════════
# PAGE: Company Analysis
# ════════════════════════════════════════════════════════════════════════════════
if page == "📊 Company Analysis":
    st.markdown("# 📊 Company ESG Analysis")
    st.markdown("Select a company to generate a full ESG report from its Guardian news articles.")
    st.markdown("---")

    companies = list_companies()
    if not companies:
        st.error("No companies found in S3. Check your bucket and prefix.")
        st.stop()

    selected = st.selectbox("Choose a company", [c.replace("_", " ").title() for c in companies])
    selected_key = selected.lower().replace(" ", "_")

    if st.button("🔍 Run ESG Analysis"):
        with st.spinner(f"Loading articles for {selected}..."):
            articles = load_company_articles(selected_key)

        if not articles:
            st.error(f"No articles found for {selected}.")
            st.stop()

        st.success(f"✅ {len(articles)} unique articles loaded — analysing with LLaMA 3.3 70B on Groq...")

        with st.spinner("Running ESG analysis... (5–15 seconds)"):
            result = analyse_esg(selected, articles)

        # Scores
        st.markdown("### ESG Scores")
        c1, c2, c3, c4 = st.columns(4)
        with c1:
            st.markdown(f'<div class="metric-box"><div class="metric-value" style="color:#4ade80">{result["environmental_score"]:.1f}</div><div class="metric-label">ENVIRONMENTAL</div></div>', unsafe_allow_html=True)
        with c2:
            st.markdown(f'<div class="metric-box"><div class="metric-value" style="color:#60a5fa">{result["social_score"]:.1f}</div><div class="metric-label">SOCIAL</div></div>', unsafe_allow_html=True)
        with c3:
            st.markdown(f'<div class="metric-box"><div class="metric-value" style="color:#c084fc">{result["governance_score"]:.1f}</div><div class="metric-label">GOVERNANCE</div></div>', unsafe_allow_html=True)
        with c4:
            sc = sentiment_color(result["sentiment"])
            st.markdown(f'<div class="metric-box"><div class="metric-value" style="color:{sc};font-size:20px">{result["sentiment"]}</div><div class="metric-label">SENTIMENT</div></div>', unsafe_allow_html=True)

        st.markdown(f"<div style='text-align:right;font-size:11px;color:#64748b;margin-top:4px'>Tokens used this request: {result['tokens_used']:,}</div>", unsafe_allow_html=True)
        st.markdown("---")

        if result["themes"]:
            st.markdown("### Key ESG Themes")
            st.markdown(" ".join([f'<span class="score-pill pill-neu">{t}</span>' for t in result["themes"]]), unsafe_allow_html=True)
            st.markdown("---")

        col_a, col_b = st.columns(2)
        with col_a:
            st.markdown("### 📋 Summary")
            st.markdown(f'<div class="esg-card">{result["summary"] or "No summary generated."}</div>', unsafe_allow_html=True)
            st.markdown("### ✅ Positives")
            st.markdown(f'<div class="esg-card" style="border-color:#1a4a2a">{result["positives"] or "None identified."}</div>', unsafe_allow_html=True)
        with col_b:
            st.markdown("### 🚩 Red Flags")
            st.markdown(f'<div class="esg-card" style="border-color:#4a1a1a">{result["red_flags"] or "None identified."}</div>', unsafe_allow_html=True)
            st.markdown("### 📰 Articles Analysed")
            seen_urls = set()
            for a in articles:
                url = a.get("webUrl", "#")
                if url in seen_urls:
                    continue
                seen_urls.add(url)
                date = a.get("webPublicationDate", "")[:10]
                title = a.get("webTitle", "Untitled")[:80]
                st.markdown(f'<div class="article-chip">📅 {date} — <a href="{url}" target="_blank" style="color:#60a5fa">{title}</a></div>', unsafe_allow_html=True)


# ════════════════════════════════════════════════════════════════════════════════
# PAGE: Compare Companies
# ════════════════════════════════════════════════════════════════════════════════
elif page == "⚖️ Compare Companies":
    st.markdown("# ⚖️ Compare ESG Across Companies")
    st.markdown("Select up to 5 companies to compare side by side.")
    st.markdown("---")

    companies = list_companies()
    display_names = [c.replace("_", " ").title() for c in companies]
    selected_display = st.multiselect("Select companies (max 5)", display_names, max_selections=5, default=display_names[:3])

    if st.button("⚖️ Run Comparison") and selected_display:
        results = {}
        progress = st.progress(0)
        status = st.empty()

        for i, name in enumerate(selected_display):
            key = name.lower().replace(" ", "_")
            status.markdown(f"Analysing **{name}**...")
            articles = load_company_articles(key)
            if articles:
                results[name] = analyse_esg(name, articles)
                results[name]["article_count"] = len(articles)
            progress.progress((i + 1) / len(selected_display))

        status.empty()
        progress.empty()

        if results:
            st.markdown("### ESG Score Comparison")
            cols = st.columns(len(results))
            for col, (company, r) in zip(cols, results.items()):
                sc = sentiment_color(r["sentiment"])
                with col:
                    st.markdown(f"""<div class="esg-card" style="text-align:center">
                        <div style="font-family:'DM Serif Display',serif;font-size:18px;margin-bottom:12px">{company}</div>
                        <span class="score-pill pill-e">E: {r['environmental_score']:.1f}</span><br>
                        <span class="score-pill pill-s">S: {r['social_score']:.1f}</span><br>
                        <span class="score-pill pill-g">G: {r['governance_score']:.1f}</span><br>
                        <div style="margin-top:10px;color:{sc}">{r['sentiment']}</div>
                        <div style="font-size:11px;color:#64748b">{r['article_count']} articles</div>
                    </div>""", unsafe_allow_html=True)

            st.markdown("---")
            for company, r in results.items():
                with st.expander(f"📋 {company} — full summary"):
                    st.write(r["summary"] or "No summary.")
                    if r["red_flags"]:
                        st.markdown(f"🚩 **Red Flags:** {r['red_flags']}")
                    if r["positives"]:
                        st.markdown(f"✅ **Positives:** {r['positives']}")


# ════════════════════════════════════════════════════════════════════════════════
# PAGE: ESG Chat
# ════════════════════════════════════════════════════════════════════════════════
elif page == "💬 ESG Chat":
    st.markdown("# 💬 ESG Chat")
    st.markdown("Ask any ESG question about a specific company or all companies.")
    st.markdown("---")

    companies = list_companies()
    display_names = ["All Companies"] + [c.replace("_", " ").title() for c in companies]
    scope = st.selectbox("Scope", display_names)

    for msg in st.session_state.chat_history:
        css = "chat-bubble-user" if msg["role"] == "user" else "chat-bubble-ai"
        icon = " " if msg["role"] == "user" else "🌿"
        st.markdown(f'<div class="{css}">{icon} {msg["content"]}</div>', unsafe_allow_html=True)

    question = st.text_input("Ask an ESG question...", placeholder="e.g. Which company has the worst carbon emissions record?")

    if st.button("Send") and question:
        st.session_state.chat_history.append({"role": "user", "content": question})

        with st.spinner("Thinking..."):
            if scope == "All Companies":
                all_articles = []
                for company in companies:
                    arts = load_company_articles(company)
                    all_articles.extend(arts[:2])  # 2 per company to manage tokens
                context = format_articles_for_prompt(all_articles)
                scope_label = "all 30 companies"
            else:
                key = scope.lower().replace(" ", "_")
                arts = load_company_articles(key)
                context = format_articles_for_prompt(arts)
                scope_label = scope

            system = (
                f"You are an expert ESG analyst. Answer questions based strictly on the "
                f"Guardian articles provided about {scope_label}. Be specific, cite article "
                f"evidence where possible, and give actionable ESG insights."
            )
            answer, tokens = ask_groq(system, f"Articles:\n{context}\n\nQuestion: {question}")
            st.session_state.total_tokens_used += tokens

        st.session_state.chat_history.append({"role": "assistant", "content": answer})
        st.rerun()

    if st.button("🗑️ Clear Chat"):
        st.session_state.chat_history = []
        st.rerun()