const $ = (id) => document.getElementById(id);
const state = { batchId: null, batchDomain: null, documents: [], activeDocumentId: null, chunkCursor: null, chunkLimit: 50, chunksLoaded: 0, chunksMore: false };
let languageRegistry = [];
let batchTimer = null;
let documentTimer = null;

function renderJsonResponse(panelId, bodyId, title, data) {
  const panel = $(panelId);
  const body = $(bodyId);
  if (!panel || !body) return;
  panel.querySelector("summary").textContent = title;
  body.textContent = JSON.stringify(data, null, 2);
  panel.classList.remove("hidden");
}
 
async function resolveSelectedDomain() {
  const selected = $("domain-select")?.value || "";
  if (selected !== "__other__") return selected;
  const customDomain = $("custom-domain")?.value.trim() || "";
  if (!customDomain) throw new Error("Enter a new domain name.");
  const created = await requestJson("/api/v1/domains", {
    method: "POST", headers: { "Content-Type": "application/json" },
    body: JSON.stringify({ domain_id: customDomain }),
  });
  renderJsonResponse("upload-response-panel", "upload-response-body", "Domain creation response", created);
  return created.domain_id;
}
 
async function requestJson(url, options = {}, retries = 2) {
  const timeoutMs = options.timeoutMs ?? 15000;
  const fetchOptions = { ...options, headers: { ...(options.headers || {}) } };
  const apiKey = sessionStorage.getItem("pdf_ingestion_api_key");
  if (apiKey && !fetchOptions.headers["X-API-Key"]) fetchOptions.headers["X-API-Key"] = apiKey;
  delete fetchOptions.timeoutMs;
  let lastError;
  for (let attempt = 0; attempt <= retries; attempt += 1) {
    const controller = new AbortController();
    const timeout = timeoutMs > 0 ? setTimeout(() => controller.abort(), timeoutMs) : null;
    try {
      const response = await fetch(url, { ...fetchOptions, signal: controller.signal });
      const body = await response.text();
      let data = {};
      try { data = body ? JSON.parse(body) : {}; } catch { data = { detail: body }; }
      if (!response.ok) {
        const detail = Array.isArray(data.detail) ? data.detail.map((item) => item.msg || item).join(", ") : data.detail;
        throw new Error(detail || data.error || `Request failed (${response.status})`);
      }
      return data;
    } catch (error) {
      lastError = error.name === "AbortError" ? new Error("Request timed out") : error;
      if (attempt < retries) await new Promise((resolve) => setTimeout(resolve, 500 * (attempt + 1)));
    } finally { if (timeout) clearTimeout(timeout); }
  }
  throw lastError || new Error("Request failed");
}

$("api-key-input")?.addEventListener("change", (event) => {
  const value = event.target.value.trim();
  if (value) sessionStorage.setItem("pdf_ingestion_api_key", value);
  else sessionStorage.removeItem("pdf_ingestion_api_key");
});
 
$("pdf-file").addEventListener("change", (event) => {
  const files = [...event.target.files];
  $("file-name").textContent = files.length ? `${files.length} file${files.length === 1 ? "" : "s"}: ${files.map((file) => file.name).join(", ")}` : "or drop one or more files here";
});
 
$("domain-select").addEventListener("change", (event) => {
  $("custom-domain-fields").classList.toggle("hidden", event.target.value !== "__other__");
  $("custom-domain").required = event.target.value === "__other__";
});
 
$("upload-form").addEventListener("submit", async (event) => {
  event.preventDefault();
  const files = [...($("pdf-file")?.files || [])];
  const domain = $("domain-select")?.value || "";
  const documentId = $("document-id-input")?.value.trim() || "";
  if (!domain) return showMessage("message", "Select a domain first.", true);
  if (!files.length) return showMessage("message", "Select at least one file.", true);
  if (documentId && files.length !== 1) return showMessage("message", "A custom document ID can only be used with one file.", true);
  try {
    if (domain === "__other__" && !$("custom-domain")?.value.trim()) return showMessage("message", "Enter a new domain name.", true);
  } catch (error) { return showMessage("message", error.message, true); }
  let uploadDomain;
  try { uploadDomain = await resolveSelectedDomain(); } catch (error) { return showMessage("message", error.message, true); }
  const form = new FormData(); form.append("domain", uploadDomain); if (documentId) form.append("document_id", documentId);
  form.append("language_mode", $("upload-language-mode").value);
  if ($("upload-language").value) form.append("language", $("upload-language").value);
  files.forEach((file) => form.append("files", file));
  $("upload-button").disabled = true; showMessage("message", "Uploading batch…");
  try {
    const data = await requestJson("/api/v1/ingestion/batches", { method: "POST", body: form, timeoutMs: 0 }, 0);
    renderJsonResponse("upload-response-panel", "upload-response-body", "Upload response", data);
    state.batchId = data.batch_id; state.batchDomain = data.domain; state.documents = data.documents || []; state.activeDocumentId = state.documents[0]?.document_id || null;
    renderBatch(data);
    const rejectionText = (data.rejected || []).map((item) => `${item.filename}: ${item.error}`).join(" | ");
    showMessage("message", `${data.accepted_files} accepted, ${data.rejected_files} rejected. ${rejectionText || `Batch ${data.batch_id}.`}`, Boolean(rejectionText));
    if (state.activeDocumentId) await loadDocument(state.activeDocumentId);
    startBatchPolling();
  } catch (error) { showMessage("message", error.message, true); }
  finally { $("upload-button").disabled = false; }
});
 
async function submitRemoteSource(url, options, button) {
  button.disabled = true;
  showMessage("source-message", "Fetching and processing source…");
  try {
    const data = await requestJson(url, { method: "POST", headers: { "Content-Type": "application/json" }, body: JSON.stringify(options), timeoutMs: 120000 }, 0);
    renderJsonResponse("upload-response-panel", "upload-response-body", "URL response", data);
    const document = data.document || data;
    state.batchDomain = document.domain_id;
    state.activeDocumentId = document.document_id;
    state.documents = [document];
    await loadDocument(document.document_id);
    showMessage("source-message", data.crawled_pages ? `Queued ${data.crawled_pages.length} Wikipedia page(s).` : `Queued ${document.document_id}.`);
  } catch (error) { showMessage("source-message", error.message, true); }
  finally { button.disabled = false; }
}
 
$("url-form").addEventListener("submit", async (event) => {
  event.preventDefault();
  try {
    const domain = await resolveSelectedDomain();
    if (!domain) return showMessage("source-message", "Select a domain first.", true);
    const url = $("source-url").value.trim();
    const documentId = $("source-document-id").value.trim() || undefined;
    if ($("source-crawl").checked) {
      // Crawl the page AND the same-site pages it links to (background job).
      await submitRemoteSource("/api/v1/sources/website", {
        url, domain_id: domain, document_id: documentId,
        language: $("source-language").value || null, language_mode: $("source-language-mode").value,
        max_depth: Number($("source-depth").value || 10),
        max_pages: Number($("source-max-pages").value || 100),
      }, $("url-button"));
    } else {
      // Single page only.
      await submitRemoteSource("/api/v1/sources/url", {
        url, domain_id: domain, document_id: documentId,
        language: $("source-language").value || null, language_mode: $("source-language-mode").value,
      }, $("url-button"));
    }
  } catch (error) { showMessage("source-message", error.message, true); }
});
 
$("wiki-form").addEventListener("submit", async (event) => {
  event.preventDefault();
  try {
    const domain = await resolveSelectedDomain();
    if (!domain) return showMessage("source-message", "Select a domain first.", true);
    await submitRemoteSource("/api/v1/sources/wikipedia", {
      title: $("wiki-title").value.trim(), language: $("wiki-language").value || "en",
      language_mode: $("wiki-language-mode").value,
      depth: Number($("wiki-depth").value || 0), max_pages: Number($("wiki-pages").value || 5), domain_id: domain,
    }, $("wiki-button"));
  } catch (error) { showMessage("source-message", error.message, true); }
});
 
async function loadDomains() {
  try {
    const selected = $("domain-select").value;
    const domains = await requestJson("/api/v1/domains");
    $("domain-select").innerHTML = '<option value="">Select a domain</option>' + domains.map((item) => `<option value="${escapeHtml(item.domain_id)}">${escapeHtml(item.name || item.domain_id)}</option>`).join("") + '<option value="__other__">Other (create new domain)</option>';
    $("domain-select").value = selected;
  } catch { /* Keep the built-in options when the API is temporarily unavailable. */ }
}
loadDomains();

async function loadLanguages() {
  try {
    const response = await requestJson("/api/v1/languages");
    languageRegistry = response.languages || [];
    const options = languageRegistry.filter((item) => item.enabled).map((item) => `<option value="${escapeHtml(item.code)}">${escapeHtml(item.name || item.code)}</option>`).join("");
    ["upload-language", "source-language"].forEach((id) => {
      const select = $(id); if (!select) return;
      const empty = id === "upload-language" ? "<option value=\"\">No hint</option>" : "<option value=\"\">All languages</option>";
      select.innerHTML = empty + options;
    });
    const wiki = $("wiki-language");
    if (wiki) wiki.innerHTML = options || "<option value=\"en\">English</option>";
  } catch (error) {
    showMessage("source-message", `Language registry unavailable: ${error.message}`, true);
  }
}
loadLanguages();

async function loadLanguageCounts() {
  try {
    const statistics = await requestJson("/api/v1/statistics");
    const counts = statistics.committed_sentence_counts_by_language || {};
    $("language-counts").textContent = Object.entries(counts).map(([language, count]) => `${language}: ${count}`).join(" · ") || "No committed sentences yet.";
  } catch { $("language-counts").textContent = "Language counts unavailable."; }
}
loadLanguageCounts();

$("status-lookup-form").addEventListener("submit", async (event) => {
  event.preventDefault();
  const documentId = $("lookup-document-id").value.trim();
  const jobId = $("lookup-job-id").value.trim();
  if (!documentId && !jobId) return showMessage("lookup-message", "Enter a document ID or job ID.", true);
  try {
    if (documentId) {
      const status = await requestJson(`/api/v1/documents/${encodeURIComponent(documentId)}/status`);
      renderJsonResponse("job-response-panel", "job-response-body", "Document status response", status);
      await loadDocument(documentId);
      showMessage("lookup-message", `Document ${documentId} status loaded.`);
      return;
    }
    const job = await requestJson(`/api/v1/processing/jobs/${encodeURIComponent(jobId)}`);
    renderJsonResponse("job-response-panel", "job-response-body", "Job status response", job);
    if (job.document_id) {
      await loadDocument(job.document_id);
      showMessage("lookup-message", `Job ${jobId} status loaded.`);
    } else {
      showMessage("lookup-message", `Job ${jobId} found.`);
    }
  } catch (error) { showMessage("lookup-message", error.message, true); }
});
 
function renderBatch(data) {
  $("batch-panel").classList.remove("hidden"); $("batch-id").textContent = data.batch_id; $("batch-domain").textContent = data.domain; $("batch-status-badge").textContent = data.status; renderJsonResponse("batch-response-panel", "batch-response-body", "Upload batch response", data); renderBatchDocuments();
}
 
function renderBatchDocuments() {
  $("batch-documents").innerHTML = state.documents.length ? state.documents.map((item) => `<button class="batch-document ${item.document_id === state.activeDocumentId ? "selected" : ""}" type="button" data-document-id="${escapeHtml(item.document_id)}"><span><strong>${escapeHtml(item.filename)}</strong><code>${escapeHtml(item.document_id)}</code></span><span class="badge" id="batch-doc-status-${escapeHtml(item.document_id)}">${escapeHtml(item.status || "queued")}</span></button>`).join("") : "<p class='muted'>No accepted documents.</p>";
  document.querySelectorAll(".batch-document").forEach((item) => item.addEventListener("click", () => loadDocument(item.dataset.documentId)));
}
 
function startBatchPolling() { clearInterval(batchTimer); batchTimer = setInterval(refreshBatch, 1500); refreshBatch(); }
 
async function refreshBatch() {
  if (!state.batchId) return;
  try {
    const batch = await requestJson(`/api/v1/batches/${encodeURIComponent(state.batchId)}`);
    renderJsonResponse("batch-response-panel", "batch-response-body", "Batch status response", batch);
    $("batch-status-badge").textContent = batch.status; $("batch-domain").textContent = batch.domain_id;
    const acceptedTotal = batch.accepted_documents ?? batch.total_documents ?? 0;
    $("batch-doc-count").textContent = `${(batch.completed_documents || 0) + (batch.failed_documents || 0)} / ${acceptedTotal}`;
    $("batch-sentence-count").textContent = batch.total_sentences || 0; $("batch-unique-count").textContent = `${batch.unique_sentences || 0} / ${batch.duplicate_sentences || 0}`; $("batch-progress").textContent = `${batch.completed_documents || 0} completed · ${batch.failed_documents || 0} failed · ${batch.retry_count || 0} retries`;
    if (batch.error) showMessage("batch-message", batch.error, true);
    await Promise.allSettled(state.documents.map(async (item) => {
      const status = await requestJson(`/api/v1/documents/${encodeURIComponent(item.document_id)}/status`); item.status = status.status;
      const badge = $(`batch-doc-status-${item.document_id}`); if (badge) badge.textContent = status.status;
      if (item.document_id === state.activeDocumentId) updateDocumentStatus(status);
    }));
    if (["completed", "completed_with_errors"].includes(batch.status) || batch.failed_documents === batch.total_documents) { clearInterval(batchTimer); if (state.activeDocumentId) await loadResults(); }
  } catch (error) { showMessage("batch-message", `Batch status temporarily unavailable: ${error.message}`, true); }
}
 
$("copy-document-id").addEventListener("click", async () => {
  if (!state.activeDocumentId) return;
  try { await navigator.clipboard.writeText(state.activeDocumentId); $("copy-document-id").textContent = "Copied"; setTimeout(() => { $("copy-document-id").textContent = "Copy ID"; }, 1200); } catch { showMessage("batch-message", "Clipboard access is unavailable.", true); }
});
 
async function loadDocument(value) {
  const requestedId = String(value || "").trim(); if (!requestedId) return showMessage("batch-message", "No document selected.", true);
  try {
    const data = await requestJson(`/api/v1/documents/${encodeURIComponent(requestedId)}`); state.activeDocumentId = data.document_id;
    renderJsonResponse("job-response-panel", "job-response-body", "Document response", data);
    $("job-panel").classList.remove("hidden"); $("results").classList.add("hidden"); $("document-name").textContent = data.filename; $("document-id").textContent = data.document_id; $("job-id").textContent = data.job_id || "—";
    renderQualitySummary(data.quality_summary);
    clearInterval(documentTimer); documentTimer = setInterval(refreshStatus, 1500); await refreshStatus();
  } catch (error) { showMessage("batch-message", error.message, true); }
}
 
function updateDocumentStatus(data) {
  const total = data.total_pages || 0; $("status-badge").textContent = data.status; $("progress").textContent = `${data.processing_percentage || 0}%`; $("pages").textContent = `${(data.completed_pages || 0) + (data.failed_pages || 0)} / ${total}`; $("latency").textContent = data.latency_ms == null ? "—" : `${data.latency_ms} ms`; $("progress-bar").style.width = `${data.processing_percentage || 0}%`; $("job-error").textContent = data.error || ""; $("status-summary").textContent = `Stage: ${data.stage || "—"} · OCR: ${data.ocr_progress || "—"} · enrichment: ${data.enrichment_progress || "—"} · failed pages/URLs: ${data.failed_pages || 0}/${data.failed_urls || 0} · retry/recovery: ${data.retry_count || 0}/${data.recovery_status || "—"}`;
}
 
async function refreshStatus() {
  if (!state.activeDocumentId) return;
  try {
    const data = await requestJson(`/api/v1/documents/${encodeURIComponent(state.activeDocumentId)}/status`); updateDocumentStatus(data); $("job-id").textContent = data.job_id || "—";
    renderJsonResponse("job-response-panel", "job-response-body", "Document status response", data);
    if (["completed", "partially_completed", "completed_with_errors", "failed"].includes(data.status)) { clearInterval(documentTimer); $("results").classList.remove("hidden"); await loadResults(); }
  } catch (error) { $("job-error").textContent = `Status unavailable: ${error.message}`; }
}
 
async function loadResults(append = false) {
  if (!state.activeDocumentId) return;
  if (!append) { state.chunkCursor = null; state.chunksLoaded = 0; $("chunks").innerHTML = "<p class='muted'>Loading chunks…</p>"; }
  const id = encodeURIComponent(state.activeDocumentId);
  const cursor = state.chunkCursor ? `&cursor=${encodeURIComponent(state.chunkCursor)}` : "";
  const results = await Promise.allSettled([requestJson(`/api/v1/documents/${id}/content?limit=${state.chunkLimit}${cursor}`), append ? Promise.resolve(null) : requestJson(`/api/v1/documents/${id}/tables`), append ? Promise.resolve(null) : requestJson(`/api/v1/documents/${id}/images`)]);
  if (results[0].status === "fulfilled") {
    const page = results[0].value || {}; const chunks = page.items || []; state.chunkCursor = page.next_cursor; state.chunksMore = Boolean(page.has_more); state.chunksLoaded += chunks.length;
    const html = chunks.map((item) => { const entities = Array.isArray(item.entities) ? item.entities : []; return `<article class="chunk"><div class="chunk-meta">${escapeHtml(item.chunk_id)} · page ${item.page_number ?? "—"} · ${escapeHtml(item.language || "unknown")} · ${item.word_count ?? 0} words · ${escapeHtml(item.sentiment || "neutral")} · ${escapeHtml(item.tone || "Calm")}${item.code_switching ? " · code-switched" : ""}</div>${escapeHtml(item.content)}${entities.length ? `<div class="chunk-entities">Entities: ${escapeHtml(entities.map((entity) => `${entity.text} (${entity.label})`).join(", "))}</div>` : ""}</article>`; }).join("");
    if (!append) $("chunks").innerHTML = ""; $("chunks").insertAdjacentHTML("beforeend", html || (!state.chunksLoaded ? "<p class='muted'>No sentence chunks found.</p>" : ""));
    const more = $("load-more-chunks"); if (more) more.remove();
    if (state.chunksMore) { $("chunks").insertAdjacentHTML("beforeend", '<button id="load-more-chunks" class="secondary-button" type="button">Load more sentences</button>'); $("load-more-chunks").addEventListener("click", () => loadResults(true)); }
  } else { $("chunks").innerHTML = `<p class="error">Chunks unavailable: ${escapeHtml(results[0].reason.message)}</p>`; }
  if (!append && results[1].status === "fulfilled") $("tables").innerHTML = renderTables(results[1].value.items || []);
  if (!append && results[2].status === "fulfilled") $("images").innerHTML = renderImageCards(results[2].value.items || []);
}
 
function renderTables(items) { return items.length ? items.map((item) => `<article class="table-card"><div class="chunk-meta">page ${item.page_number} · table ${item.table_index}</div><pre>${escapeHtml(item.markdown)}</pre></article>`).join("") : "<p class='muted'>No tables found.</p>"; }
function renderImages(items) { return items.length ? items.map((item) => `<article class="image-card"><div class="chunk-meta">page ${item.page_number} · image ${item.image_index} · confidence ${item.ocr_confidence ?? "—"}</div><pre>${escapeHtml(item.ocr_text || "No OCR text found.")}</pre>`).join("") : "<p class='muted'>No OCR image records found.</p>"; }
function renderQualitySummary(summary) { if (!summary) { $("document-quality").innerHTML = ""; return; } $("document-quality").innerHTML = `<strong>Quality & NLP</strong><span>${summary.sentence_count ?? 0} sentences · ${summary.word_count ?? 0} words · ${summary.code_switching_sentence_count ?? 0} code-switched</span><span>${escapeHtml(Object.entries(summary.sentiment_counts || {}).map(([key, value]) => `${key}: ${value}`).join(" · ") || "No sentiment data")}</span>${summary.warnings?.length ? `<span class="quality-warning">${escapeHtml(summary.warnings.join(" "))}</span>` : ""}`; }

function renderImageCards(items) { return items.length ? items.map((item) => `<article class="image-card"><div class="chunk-meta">page ${item.page_number} · image ${item.image_index} · confidence ${item.ocr_confidence ?? "—"}</div>${item.image_id ? `<img loading="lazy" alt="Extracted image" src="/api/v1/documents/${encodeURIComponent(state.activeDocumentId)}/images/${encodeURIComponent(item.image_id)}/artifact">` : ""}<pre>${escapeHtml(item.ocr_text || "No OCR text found.")}</pre></article>`).join("") : "<p class='muted'>No OCR image records found.</p>"; }
 
$("export-batch").addEventListener("click", () => requestExport(`/api/v1/batches/${encodeURIComponent(state.batchId)}/export`));
$("export-domain").addEventListener("click", () => requestExport(`/api/v1/domains/${encodeURIComponent(state.batchDomain)}/export`));
async function requestExport(url) { if (!state.batchId) return showMessage("batch-message", "Upload a batch first.", true); try { const data = await requestJson(url, { method: "POST" }); showMessage("batch-message", `Export queued${data.export_id ? `: ${data.export_id}` : "."}`); } catch (error) { showMessage("batch-message", error.message, true); } }
 
$("search-button").addEventListener("click", runSearch);
$("search-input").addEventListener("keydown", (event) => { if (event.key === "Enter") runSearch(); });
async function runSearch() { const query = $("search-input")?.value.trim() || ""; if (!query) return showMessage("search-message", "Enter a search query.", true); try { const response = await requestJson(`/api/v1/search?query=${encodeURIComponent(query)}&limit=20`); const rows = response.items || response; $("search-results").innerHTML = rows.length ? rows.map((row) => `<article class="chunk"><div class="chunk-meta">score ${row.score} · document ${escapeHtml(row.document_id)} · page ${row.page_number}</div>${escapeHtml(row.content)}</article>`).join("") : "<p class='muted'>No semantic matches found.</p>"; showMessage("search-message", `${rows.length} result(s).`); } catch (error) { showMessage("search-message", error.message, true); } }
 
$("language-register-form")?.addEventListener("submit", async (event) => {
  event.preventDefault();
  try {
    await requestJson("/api/v1/languages", { method: "POST", headers: { "Content-Type": "application/json" },
      body: JSON.stringify({ code: $("registry-code").value.trim(), name: $("registry-name").value.trim(), script: $("registry-script").value.trim() }) }, 0);
    showMessage("registry-message", "Language registered; selections refreshed.");
    await loadLanguages();
  } catch (error) { showMessage("registry-message", error.message, true); }
});

function showMessage(id, message, error = false) { const element = $(id); if (!element) return; element.textContent = message; element.classList.toggle("error", error); }
function escapeHtml(value) { return String(value).replace(/[&<>'"]/g, (char) => ({"&":"&amp;", "<":"&lt;", ">":"&gt;", "'":"&#39;", "\"":"&quot;"}[char])); }
 
