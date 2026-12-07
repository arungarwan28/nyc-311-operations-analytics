/*
 * NYC 311 operations dashboard.
 *
 * Plain browser JavaScript: no build step, no runtime dependencies. The page
 * reads the JSON published by `python -m nyc311.cli analyze` from ./data/ and
 * renders it. When a file is missing or a run id disagrees, the page says so
 * instead of showing stale numbers as current.
 */

(() => {
  "use strict";

  const DATA = {
    dashboard: "data/dashboard.json",
    status: "data/status.json",
    insights: "data/insights.json",
  };

  const STATE_LABEL = {
    ok: "Published",
    warn: "Published with warnings",
    failed: "Publication failed",
    incomplete: "Backfill incomplete",
    running: "Run in progress",
    missing: "No published data",
  };

  const $ = (selector) => document.querySelector(selector);

  function el(tag, attrs = {}, children = []) {
    const node = document.createElement(tag);
    for (const [key, value] of Object.entries(attrs)) {
      if (value === null || value === undefined || value === false) continue;
      if (key === "class") node.className = value;
      else if (key === "text") node.textContent = value;
      else if (key === "title") node.title = value;
      else node.setAttribute(key, value);
    }
    for (const child of [].concat(children)) {
      if (child === null || child === undefined) continue;
      node.append(child instanceof Node ? child : document.createTextNode(String(child)));
    }
    return node;
  }

  function svgEl(tag, attrs = {}, children = []) {
    const node = document.createElementNS("http://www.w3.org/2000/svg", tag);
    for (const [key, value] of Object.entries(attrs)) {
      if (value === null || value === undefined) continue;
      node.setAttribute(key, String(value));
    }
    for (const child of [].concat(children)) {
      if (child === null || child === undefined) continue;
      node.append(child);
    }
    return node;
  }

  function isNumber(value) {
    return typeof value === "number" && Number.isFinite(value);
  }

  function fmtInt(value) {
    return isNumber(value) ? Math.round(value).toLocaleString("en-US") : "—";
  }

  function fmtPct(value, digits = 1) {
    return isNumber(value) ? `${(value * 100).toFixed(digits)}%` : "—";
  }

  function fmtPoints(value) {
    if (!isNumber(value)) return "—";
    const sign = value > 0 ? "+" : "";
    return `${sign}${(value * 100).toFixed(1)} pp`;
  }

  function fmtHours(value) {
    if (!isNumber(value)) return "—";
    if (value >= 48) return `${(value / 24).toFixed(1)} d`;
    return `${value.toFixed(1)} h`;
  }

  function fmtDate(value) {
    if (!value) return "—";
    const text = String(value);
    const parsed = new Date(text.length === 10 ? `${text}T00:00:00Z` : text);
    if (Number.isNaN(parsed.getTime())) return text;
    return parsed.toLocaleString("en-US", {
      year: "numeric",
      month: "short",
      day: "numeric",
      hour: text.includes("T") ? "2-digit" : undefined,
      minute: text.includes("T") ? "2-digit" : undefined,
      timeZone: "UTC",
    });
  }

  function fmtMonth(value) {
    if (!value) return "—";
    const parsed = new Date(`${String(value).slice(0, 7)}-01T00:00:00Z`);
    if (Number.isNaN(parsed.getTime())) return String(value).slice(0, 7);
    return parsed.toLocaleString("en-US", {
      month: "short",
      year: "numeric",
      timeZone: "UTC",
    });
  }

  function fmtShortMonth(value) {
    if (!value) return "";
    const parsed = new Date(`${String(value).slice(0, 7)}-01T00:00:00Z`);
    if (Number.isNaN(parsed.getTime())) return String(value).slice(0, 7);
    return parsed.toLocaleString("en-US", {
      month: "short",
      year: "2-digit",
      timeZone: "UTC",
    });
  }

  function percentageGapCell(value) {
    const cell = el("td", { class: "num" });
    if (!isNumber(value)) return cell;
    cell.textContent = fmtPoints(value);
    if (Math.abs(value) >= 0.0005) {
      cell.classList.add(value > 0 ? "pos" : "neg");
    }
    return cell;
  }

  async function loadJson(path) {
    try {
      const response = await fetch(path, { cache: "no-store" });
      if (!response.ok) return { ok: false, reason: `HTTP ${response.status}` };
      return { ok: true, data: await response.json() };
    } catch (error) {
      return { ok: false, reason: String(error && error.message ? error.message : error) };
    }
  }

  function renderMeta(dashboard, status) {
    const meta = dashboard.meta || {};
    const pairs = [
      ["As of", fmtDate(meta.as_of || (status && status.as_of))],
      ["Source updated", fmtDate(meta.source_updated_at || (status && status.source_updated_at))],
      ["Generated", fmtDate(meta.generated_at)],
      ["Detail window", meta.detail_start ? `From ${fmtMonth(meta.detail_start)}` : "—"],
      ["Detail rows", fmtInt(meta.detail_rows)],
      ["Open requests", fmtInt(meta.open_requests)],
      ["Dataset", meta.dataset_id || "—"],
      ["Last run", meta.run_id || "—"],
    ];
    const list = $("#meta");
    list.replaceChildren(
      ...pairs.map(([label, value]) =>
        el("div", {}, [el("dt", { text: label }), el("dd", { text: value })])
      )
    );
  }

  function renderBanners(dashboard, status) {
    const banner = $("#status-banner");
    const demoBanner = $("#demo-banner");
    const state = status && status.state ? status.state : dashboard ? "ok" : "missing";
    const stale =
      dashboard &&
      status &&
      status.dashboard_run_id !== undefined &&
      dashboard.meta &&
      dashboard.meta.run_id !== status.dashboard_run_id;

    if (dashboard && dashboard.meta && dashboard.meta.demo) {
      demoBanner.hidden = false;
      demoBanner.replaceChildren(
        el("strong", { text: "Synthetic demo data." }),
        " These figures were generated to exercise the dashboard and are not live NYC 311 findings."
      );
    }

    if (!status && dashboard) {
      banner.hidden = false;
      banner.className = "banner banner-warn";
      banner.replaceChildren(
        el("strong", { text: "Publication status unavailable." }),
        el("span", {
          class: "banner-detail",
          text: "status.json could not be loaded; the figures may be stale.",
        })
      );
      return;
    }

    if (!dashboard && status && (state === "ok" || state === "warn")) {
      banner.hidden = false;
      banner.className = "banner banner-warn";
      banner.replaceChildren(
        el("strong", { text: "Status only." }),
        el("span", {
          class: "banner-detail",
          text: "status.json was published, but dashboard.json is missing; no analysis is available.",
        })
      );
      return;
    }

    banner.hidden = false;
    banner.className = `banner banner-${state}`;
    const label = el("strong", { text: `${STATE_LABEL[state] || state}.` });
    let detail = "";
    if (state === "ok") {
      detail = status && status.source_updated_at
        ? `Data reflects the source update of ${fmtDate(status.source_updated_at)}.`
        : "The store passed validation, coverage, and quality checks.";
    } else if (state === "warn") {
      detail = "The store passed critical checks but has data-quality warnings. They are listed below.";
    } else if (state === "failed") {
      detail = (status && status.error) || "The last publication failed. The page may show the previous successful build.";
    } else if (state === "incomplete") {
      detail = "The Phase 2 backfill or open snapshot is not complete, so no authoritative analysis is published.";
    } else if (state === "running") {
      detail = "An ingestion run is in progress. Figures are from the previous successful publication.";
    } else if (state === "missing") {
      detail = status && status.checkpoint
        ? "The checkpoint and run history exist, but dashboard.json has not been published yet. Run analyze after a successful update."
        : "No checkpoint or run history has been published yet.";
    }
    banner.replaceChildren(label, el("span", { class: "banner-detail", text: detail }));

    if (stale) {
      banner.classList.remove("banner-ok");
      banner.classList.add("banner-warn");
      banner.append(
        el("span", {
          class: "banner-detail",
          text: `dashboard.json (run ${dashboard.meta.run_id || "unknown"}) and status.json (run ${
            status.dashboard_run_id || "unknown"
          }) are from different publications; treat the page as stale.`,
        })
      );
    }
  }

  function renderKpis(dashboard) {
    const summary = dashboard.summary || {};
    const cards = [
      {
        label: "Detail requests",
        value: fmtInt(summary.detail_requests),
        sub: "Latest row per request, 24-month window",
      },
      {
        label: "Open rate",
        value: fmtPct(summary.detail_open_rate),
        sub: `${fmtInt(summary.detail_open_requests)} still open`,
      },
      {
        label: "Median resolution",
        value: fmtHours(summary.median_resolution_hours),
        sub: `${fmtInt(summary.timed_closed_requests)} timed closures${
          summary.median_resolution_hours === null ? " — below minimum sample" : ""
        }`,
      },
      {
        label: "P90 resolution",
        value: fmtHours(summary.p90_resolution_hours),
        sub: "Closed requests, non-negative durations",
      },
      {
        label: "Open backlog",
        value: fmtInt(summary.open_backlog),
        sub: "Detail open requests plus snapshot",
      },
      {
        label: "Open 91+ days",
        value: fmtPct(summary.open_over_90_share),
        sub: `${fmtInt(summary.open_over_90_days)} requests`,
      },
    ];
    $("#kpis").replaceChildren(
      ...cards.map((card) =>
        el("article", { class: "kpi" }, [
          el("p", { class: "kpi-label", text: card.label }),
          el("p", { class: "kpi-value", text: card.value }),
          el("p", { class: "kpi-sub", text: card.sub }),
        ])
      )
    );
  }

  function renderForecast(dashboard) {
    const forecast = dashboard.forecast;
    const container = $("#forecast");
    if (!forecast) {
      container.replaceChildren(el("p", { class: "note", text: "No projection was published for this build." }));
      return;
    }
    if (!forecast.available) {
      container.replaceChildren(
        el("p", { class: "note", text: forecast.reason || "Not enough complete months to project." }),
        el("p", { class: "note", text: forecast.caveat || "" })
      );
      return;
    }
    const cards = forecast.next_months.map((month) =>
      el("article", { class: "kpi" }, [
        el("p", { class: "kpi-label", text: fmtMonth(`${month.created_month}-01`) }),
        el("p", { class: "kpi-value", text: fmtInt(month.projected_requests) }),
        el("p", { class: "kpi-sub", text: "projected requests" }),
      ])
    );
    const slope = forecast.slope_requests_per_month;
    let trend;
    if (!isNumber(slope) || Math.abs(slope) < 0.5) {
      trend = "essentially flat";
    } else if (slope > 0) {
      trend = `rising about ${fmtInt(Math.abs(slope))} requests per month`;
    } else {
      trend = `falling about ${fmtInt(Math.abs(slope))} requests per month`;
    }
    container.replaceChildren(
      el("div", { class: "kpi-grid" }, cards),
      el("p", {
        class: "note",
        text: `${forecast.method} (${forecast.window_start} to ${forecast.window_end}): ${trend}, R² ${isNumber(forecast.r_squared) ? forecast.r_squared.toFixed(2) : "—"}. Average volume in the fitted window: ${fmtInt(
          forecast.average_requests
        )}.`,
      }),
      el("p", { class: "note", text: forecast.caveat })
    );
  }

  function monthlyChart(rows) {
    const width = 900;
    const height = 340;
    const pad = { top: 26, right: 58, bottom: 46, left: 70 };
    const plotW = width - pad.left - pad.right;
    const plotH = height - pad.top - pad.bottom;
    if (!rows.length) {
      return el("p", { class: "note", text: "No monthly rows were published." });
    }

    const maxVolume = Math.max(...rows.map((row) => row.requests || 0), 1);
    const roughStep = maxVolume / 4;
    const magnitude = 10 ** Math.floor(Math.log10(roughStep || 1));
    const step = Math.max(1, Math.ceil(roughStep / magnitude) * magnitude);
    const volumeTop = step * 4;
    const slot = plotW / rows.length;
    const barWidth = Math.max(3, Math.min(26, slot * 0.64));
    const x = (index) => pad.left + slot * index + slot / 2;
    const y = (value) => pad.top + plotH - (value / volumeTop) * plotH;
    const yRate = (value) => pad.top + plotH - value * plotH;

    const parts = [];

    for (let tick = 0; tick <= 4; tick += 1) {
      const value = step * tick;
      const yy = y(value);
      parts.push(svgEl("line", { class: "grid-line", x1: pad.left, x2: width - pad.right, y1: yy, y2: yy }));
      parts.push(
        svgEl("text", { class: "axis-label", x: pad.left - 10, y: yy + 4, "text-anchor": "end" }, [
          document.createTextNode(fmtInt(value)),
        ])
      );
    }

    rows.forEach((row, index) => {
      const value = row.requests || 0;
      const bar = svgEl("rect", {
        class: "bar",
        x: x(index) - barWidth / 2,
        y: y(value),
        width: barWidth,
        height: Math.max(1, pad.top + plotH - y(value)),
        rx: 2,
      }, [
        svgEl("title", {}, [
          document.createTextNode(
            `${fmtMonth(`${String(row.created_month || "").slice(0, 7)}-01`)}: ${fmtInt(value)} requests · open ${fmtPct(
              row.open_rate
            )}${row.closed_30d_rate === null || row.closed_30d_rate === undefined ? "" : ` · 30-day closed ${fmtPct(row.closed_30d_rate)}`}`
          ),
        ]),
      ]);
      parts.push(bar);
    });

    const segments = [];
    let current = [];
    rows.forEach((row, index) => {
      if (isNumber(row.closed_30d_rate)) {
        current.push([x(index), yRate(row.closed_30d_rate)]);
      } else if (current.length) {
        segments.push(current);
        current = [];
      }
    });
    if (current.length) segments.push(current);

    for (const segment of segments) {
      if (segment.length === 1) {
        parts.push(svgEl("circle", { class: "rate-dot", cx: segment[0][0], cy: segment[0][1], r: 2.5 }));
      } else {
        parts.push(
          svgEl("polyline", {
            class: "rate-line",
            points: segment.map(([px, py]) => `${px},${py}`).join(" "),
          })
        );
      }
    }

    for (let tick = 0; tick <= 2; tick += 1) {
      const value = tick / 2;
      const yy = yRate(value);
      parts.push(
        svgEl("text", { class: "axis-label", x: width - pad.right + 10, y: yy + 4, "text-anchor": "start" }, [
          document.createTextNode(`${Math.round(value * 100)}%`),
        ])
      );
    }

    const labelEvery = Math.max(1, Math.ceil(rows.length / 8));
    rows.forEach((row, index) => {
      if (index % labelEvery !== 0 && index !== rows.length - 1) return;
      parts.push(
        svgEl("text", { class: "axis-label", x: x(index), y: height - 18, "text-anchor": "middle" }, [
          document.createTextNode(fmtShortMonth(row.created_month)),
        ])
      );
    });

    parts.push(svgEl("rect", { class: "legend-swatch", x: pad.left, y: 4, width: 12, height: 10, rx: 2 }));
    parts.push(svgEl("text", { class: "legend", x: pad.left + 18, y: 13 }, [document.createTextNode("Requests")]));
    parts.push(svgEl("line", { class: "legend-line", x1: pad.left + 100, x2: pad.left + 122, y1: 9, y2: 9 }));
    parts.push(
      svgEl("text", { class: "legend", x: pad.left + 128, y: 13 }, [
        document.createTextNode("Share closed within 30 days (right axis)"),
      ])
    );

    const svg = svgEl(
      "svg",
      {
        viewBox: `0 0 ${width} ${height}`,
        role: "img",
        "aria-label": "Monthly request volume with the share of mature cohorts closed within 30 days",
      },
      parts
    );
    return svg;
  }

  function renderMonthly(dashboard) {
    const rows = Array.isArray(dashboard.monthly) ? dashboard.monthly : [];
    const chart = monthlyChart(rows);
    $("#monthly-chart").replaceChildren(chart);

    const complete = rows.filter((row) => row.mature_30d);
    const latest = rows[rows.length - 1];
    const note = [];
    if (complete.length) {
      const best = complete.reduce((a, b) => (b.closed_30d_rate > a.closed_30d_rate ? b : a));
      const worst = complete.reduce((a, b) => (b.closed_30d_rate < a.closed_30d_rate ? b : a));
      note.push(
        `Among ${complete.length} mature cohorts, 30-day closure ranges from ${fmtPct(worst.closed_30d_rate)} (${fmtMonth(
          `${String(worst.created_month).slice(0, 7)}-01`
        )}) to ${fmtPct(best.closed_30d_rate)} (${fmtMonth(`${String(best.created_month).slice(0, 7)}-01`)}).`
      );
    } else {
      note.push("No cohort is mature enough for a 30-day closure rate yet.");
    }
    if (latest) {
      note.push(
        `The latest month, ${fmtMonth(`${String(latest.created_month).slice(0, 7)}-01`)}, is partial by design and should not be compared with complete months.`
      );
    }
    $("#monthly-note").textContent = note.join(" ");
  }

  function buildTable(table, rows) {
    const body = table.querySelector("tbody");
    body.replaceChildren(...rows);
  }

  function renderAgencyTables(dashboard) {
    const minSample =
      dashboard.suppression && isNumber(dashboard.suppression.min_sample)
        ? dashboard.suppression.min_sample
        : null;

    const medianCell = (row) => {
      const cell = el("td", { class: "num" });
      if (row.insufficient_data) {
        cell.textContent = "—";
        cell.title = minSample
          ? `Fewer than ${minSample} timed closures`
          : "Below the minimum sample";
      } else {
        cell.textContent = fmtHours(row.p50);
      }
      return cell;
    };

    const agencyRows = (dashboard.agencies || []).map((row) =>
      el("tr", {}, [
        el("td", { text: row.agency }),
        el("td", { class: "num", text: fmtInt(row.requests) }),
        el("td", { class: "num", text: fmtPct(row.open_rate) }),
        el("td", { class: "num", text: fmtPct(row.expected_open_rate) }),
        percentageGapCell(row.open_rate_gap_vs_mix),
        medianCell(row),
        el("td", { class: "num", text: row.insufficient_data ? "—" : fmtHours(row.p90) }),
      ])
    );
    buildTable($("#agency-table"), agencyRows);

    const boroughRows = (dashboard.boroughs || []).map((row) =>
      el("tr", {}, [
        el("td", { text: row.borough }),
        el("td", { class: "num", text: fmtInt(row.requests) }),
        el("td", { class: "num", text: fmtPct(row.open_rate) }),
        el("td", { class: "num", text: fmtPct(row.expected_open_rate) }),
        percentageGapCell(row.open_rate_gap_vs_mix),
        medianCell(row),
        el("td", { class: "num", text: row.insufficient_data ? "—" : fmtHours(row.p90) }),
      ])
    );
    buildTable($("#borough-table"), boroughRows);

    $("#agency-note").textContent = minSample
      ? `Percentiles are suppressed below ${minSample} timed closures; counts and open rates are never suppressed.`
      : "Percentiles are suppressed below the run's minimum sample; counts and open rates are never suppressed.";
  }

  function barList(rows, maxValue) {
    const list = el("div", { class: "bars" });
    const scale = maxValue || Math.max(...rows.map((row) => row.value), 1);
    rows.forEach((row) => {
      list.append(
        el("div", { class: "bar-row" }, [
          el("span", { class: "bar-name", text: row.label, title: row.title || row.label }),
          el("span", { class: "bar-track" }, [
            el("span", { class: "bar-fill", style: `width: ${Math.max(1, (row.value / scale) * 100)}%` }),
          ]),
          el("span", { class: "bar-value", text: row.display }),
        ])
      );
    });
    return list;
  }

  function renderComplaintMix(dashboard) {
    const rows =
      Array.isArray(dashboard.complaint_types) && dashboard.complaint_types.length
        ? dashboard.complaint_types
        : Array.isArray(dashboard.complaint_mix)
        ? dashboard.complaint_mix
        : [];
    const total =
      (dashboard.summary && isNumber(dashboard.summary.detail_requests) && dashboard.summary.detail_requests) ||
      rows.reduce((sum, row) => sum + (row.requests || 0), 0);
    const ranked = [...rows]
      .sort((a, b) => (b.requests || 0) - (a.requests || 0) || String(a.complaint_type).localeCompare(String(b.complaint_type)))
      .slice(0, 10)
      .map((row) => ({
        label: row.complaint_type || "Unspecified",
        value: row.requests || 0,
        display: `${fmtInt(row.requests)} · ${fmtPct(total ? (row.requests || 0) / total : 0)}`,
      }));
    const container = $("#complaint-mix");
    if (!ranked.length) {
      container.replaceChildren(el("p", { class: "note", text: "No complaint-mix rows were published." }));
      return;
    }
    container.replaceChildren(barList(ranked));
    container.append(el("p", { class: "note", text: "Top 10 types shown; shares are of all detail requests." }));
  }

  function renderAging(dashboard) {
    const rows = Array.isArray(dashboard.open_aging) ? dashboard.open_aging : [];
    const bands =
      (dashboard.suppression && dashboard.suppression.aging_bands) ||
      ["0-7", "8-30", "31-90", "91+"];
    const counts = new Map(bands.map((band) => [band, 0]));
    for (const row of rows) {
      counts.set(row.age_band, (counts.get(row.age_band) || 0) + (row.open_requests || 0));
    }
    const total = [...counts.values()].reduce((sum, value) => sum + value, 0);
    const container = $("#aging");
    if (!total) {
      container.replaceChildren(el("p", { class: "note", text: "The open population is empty." }));
      return;
    }
    const ranked = bands.map((band) => ({
      label: `${band} days`,
      value: counts.get(band) || 0,
      display: `${fmtInt(counts.get(band) || 0)} · ${fmtPct((counts.get(band) || 0) / total)}`,
    }));
    container.replaceChildren(barList(ranked, total));
    container.append(
      el("p", { class: "note", text: `${fmtInt(total)} open requests in total. The 91+ band includes pre-window snapshot rows.` })
    );
  }

  function renderGeography(dashboard) {
    const rows = (dashboard.geography || []).map((row) =>
      el("tr", {}, [
        el("td", { text: row.borough }),
        el("td", { text: row.incident_zip }),
        el("td", { text: row.community_board }),
        el("td", { class: "num", text: fmtInt(row.requests) }),
        el("td", { class: "num", text: fmtPct(row.open_rate) }),
        el("td", { class: "num", text: row.insufficient_data ? "—" : fmtHours(row.p50) }),
      ])
    );
    buildTable($("#geography-table"), rows);
  }

  function renderQuality(dashboard) {
    const quality = dashboard.data_quality || {};
    const checks = Array.isArray(quality.checks) ? quality.checks : [];
    const status = quality.status || "unknown";
    const summary = el("div", { class: "quality-summary" }, [
      el("span", { class: `pill pill-${status}`, text: status }),
      el("span", {
        text: `${fmtInt(quality.detail_rows)} detail rows · ${fmtInt(quality.snapshot_rows)} snapshot rows · ${fmtInt(
          quality.quarantine_rows
        )} quarantined`,
      }),
      el("span", { text: `${fmtInt(quality.critical_count)} critical · ${fmtInt(quality.warning_count)} warning` }),
    ]);

    const attention = checks.filter((check) => check.status !== "pass");
    const passing = checks.filter((check) => check.status === "pass");

    const checkRow = (check) =>
      el("div", { class: "check" }, [
        el("span", { class: `pill pill-${check.status || "pass"}`, text: check.status || "pass" }),
        el("div", {}, [
          el("div", { text: check.label || check.check }),
          el("div", { class: "check-detail", text: check.detail || "" }),
        ]),
        el("span", {
          class: "check-count",
          text: `${fmtInt(check.count)}${check.denominator ? ` / ${fmtInt(check.denominator)}` : ""}`,
        }),
      ]);

    const container = $("#quality");
    container.replaceChildren(summary);
    if (attention.length) {
      container.append(el("div", { class: "check-list" }, attention.map(checkRow)));
    } else {
      container.append(el("p", { class: "note", text: "Every quality check passed." }));
    }
    if (passing.length) {
      const details = el("details", {}, [el("summary", { text: `Show ${passing.length} passing check(s)` })]);
      details.append(el("div", { class: "check-list" }, passing.map(checkRow)));
      container.append(details);
    }
    $("#quality-note").textContent =
      quality.status === "fail"
        ? "A critical check failed; the pipeline blocks publication of this build."
        : "Warnings are retained and shown rather than silently corrected.";
  }

  function findingCard(item, { showAction = false } = {}) {
    const head = el("div", { class: "finding-head" }, [
      el("h3", { text: item.title || item.id || "Finding" }),
      el("span", { class: "tag", text: item.metric || (item.priority ? `${item.priority} priority` : "") }),
    ]);
    const children = [head];
    if (showAction && item.priority) {
      children.push(el("span", { class: `pill pill-${item.priority}`, text: item.priority }));
    }
    if (item.action) children.push(el("p", { text: item.action }));
    if (item.detail) children.push(el("p", { text: item.detail }));
    if (item.evidence) children.push(el("p", { text: item.evidence }));
    if (item.caveat) children.push(el("p", { class: "caveat", text: item.caveat }));
    return el("article", { class: "finding" }, children);
  }

  function renderRecommendations(dashboard) {
    const rows = Array.isArray(dashboard.recommendations) ? dashboard.recommendations : [];
    const container = $("#recommendations");
    if (!rows.length) {
      container.replaceChildren(
        el("p", { class: "note", text: "No recommendation crossed its threshold for this build." })
      );
      return;
    }
    container.replaceChildren(...rows.map((item) => findingCard(item, { showAction: true })));
  }

  function renderInsights(dashboard, standalone) {
    const rows = Array.isArray(dashboard.insights)
      ? dashboard.insights
      : Array.isArray(standalone)
      ? standalone
      : [];
    const container = $("#insights");
    if (!rows.length) {
      container.replaceChildren(el("p", { class: "note", text: "No findings were published." }));
      return;
    }
    container.replaceChildren(...rows.map((item) => findingCard(item)));
  }

  function renderDefinitions(dashboard) {
    const definitions = Array.isArray(dashboard.definitions) ? dashboard.definitions : [];
    const suppression = dashboard.suppression || {};
    const container = $("#definitions");
    if (!definitions.length) {
      container.replaceChildren(el("p", { class: "note", text: "No metric definitions were published." }));
      return;
    }
    const list = el("div", {});
    definitions.forEach((definition) => {
      list.append(
        el("div", { class: "definition" }, [
          el("strong", { text: `${definition.label} (${definition.unit})` }),
          el("span", { text: definition.definition }),
          el("div", { class: "caveat", text: definition.caveat }),
        ])
      );
    });
    container.append(
      el("p", {
        class: "note",
        text: suppression.suppressed || "Percentiles are suppressed below the run's minimum sample.",
      })
    );
    container.append(list);
    container.append(
      el("p", {
        class: "note",
        text: "Percentiles describe closed requests only. Open work has no duration, so a jurisdiction that closes less can look faster; read the percentiles beside the open rate and open-request aging.",
      })
    );
  }

  function showEmpty(dashboardResult, statusResult) {
    $("#empty-state").hidden = false;
    const status = statusResult.ok ? statusResult.data : null;
    const parts = [];
    if (!dashboardResult.ok) parts.push(`dashboard.json: ${dashboardResult.reason}.`);
    if (!statusResult.ok) parts.push(`status.json: ${statusResult.reason}.`);
    if (status && status.error) parts.push(`Last error: ${status.error}`);
    $("#empty-status").textContent = parts.join(" ");
  }

  function renderAll(dashboard, status, standaloneInsights) {
    document.title = `NYC 311 Service Operations · ${dashboard.meta && dashboard.meta.as_of ? dashboard.meta.as_of : "Analysis"}`;
    renderMeta(dashboard, status);
    renderBanners(dashboard, status);
    renderKpis(dashboard);
    renderForecast(dashboard);
    renderMonthly(dashboard);
    renderRecommendations(dashboard);
    renderAgencyTables(dashboard);
    renderComplaintMix(dashboard);
    renderAging(dashboard);
    renderGeography(dashboard);
    renderQuality(dashboard);
    renderInsights(dashboard, standaloneInsights);
    renderDefinitions(dashboard);
    $("#content").hidden = false;
  }

  async function main() {
    const [dashboardResult, statusResult, insightsResult] = await Promise.all([
      loadJson(DATA.dashboard),
      loadJson(DATA.status),
      loadJson(DATA.insights),
    ]);

    if (!dashboardResult.ok) {
      if (statusResult.ok) renderBanners(null, statusResult.data);
      showEmpty(dashboardResult, statusResult);
      return;
    }

    const standaloneInsights = insightsResult.ok ? insightsResult.data : null;
    try {
      renderAll(
        dashboardResult.data,
        statusResult.ok ? statusResult.data : null,
        standaloneInsights
      );
    } catch (error) {
      const banner = $("#status-banner");
      banner.hidden = false;
      banner.className = "banner banner-failed";
      banner.replaceChildren(
        el("strong", { text: "The dashboard could not render the published data." }),
        el("span", { class: "banner-detail", text: String(error && error.message ? error.message : error) })
      );
      throw error;
    }
  }

  document.addEventListener("DOMContentLoaded", main);
})();
