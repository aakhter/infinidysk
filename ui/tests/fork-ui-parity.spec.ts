import { test, expect } from "@playwright/test";
const fixture = (screen: string) =>
  `/tests/fork-ui-parity.html?screen=${screen}`;

test("imported repair evidence is grouped by status and collapsed", async ({ page }) => {
  await page.goto(`${fixture("legacy-repairs")}&entry=/health`);
  await expect(page.getByText("Showing the latest 128 records")).toBeVisible();
  const groups = page.locator("section summary");
  await expect(groups).toHaveCount(2);
  await expect(groups.nth(0)).toContainText("Awaiting replacement proof");
  await expect(groups.nth(0).getByText("1 record", { exact: true })).toBeVisible();
  await expect(groups.nth(1)).toContainText("Replacement observed · No source linked");
  await expect(groups.nth(1).getByText("127 records", { exact: true })).toBeVisible();
  const table = page.getByRole("table");
  await expect(table).toHaveCount(0);
  await groups.nth(1).focus();
  await page.keyboard.press("Enter");
  await expect(table.getByRole("row")).toHaveCount(128);
  await expect(table.getByText("aaaaaaaaaaaaaaa0")).toBeVisible();
  expect(await page.evaluate(() => document.documentElement.scrollWidth <= innerWidth)).toBe(true);
  await page.keyboard.press("Enter");
  await expect(table).toHaveCount(0);
});

test("fork feature navigation is visible", async ({ page }) => {
  await page.goto(fixture("nav"));
  for (const label of ["Native Cache", "Library", "Smart Prefetch"])
    await expect(
      page.getByRole("link", { name: label, exact: true }),
    ).toBeVisible();
  await expect(
    page.getByRole("link", { name: "Media Library", exact: true }),
  ).toHaveCount(0);
  await expect(
    page.getByRole("link", { name: "Plex Library", exact: true }),
  ).toHaveCount(0);
});
test("original cache is visible, protected and inspectable", async ({
  page,
}, info) => {
  await page.goto(fixture("cache"));
  await expect(
    page.getByRole("heading", { name: "Original cache storage" }),
  ).toBeVisible();
  for (let i = 1; i <= 4; i++)
    await expect(
      page.getByRole("heading", { name: `fixture-folder-${i}` }),
    ).toBeVisible();
  await expect(
    page.getByText(/12 hits · 3 misses since restart/),
  ).toBeVisible();
  await page.getByRole("tab", { name: "Files", exact: true }).click();
  const file = page.getByRole("row").filter({ hasText: "Fixture cached file" });
  const protectedFile = page
    .getByRole("row")
    .filter({ hasText: "Fixture protected file" });
  await expect(
    protectedFile.getByRole("button", { name: "Pin", exact: true }),
  ).toBeDisabled();
  await expect(
    file.getByRole("button", { name: "Evict", exact: true }),
  ).toBeDisabled();
  await file.getByRole("button", { name: "Pin", exact: true }).click();
  await expect(
    file.getByRole("button", { name: "Unpin", exact: true }),
  ).toBeVisible();
  await file.getByRole("button", { name: "Ranges" }).click();
  await page.getByRole("button", { name: "Verify cached sample" }).click();
  await expect(
    page.getByText("4.0 MB verified against the catalogue hash"),
  ).toBeVisible();
  expect(
    await page.evaluate(() =>
      window.__mock.calls
        .filter((c) => c.method === "POST")
        .every(
          (c) => (c.data.entry ?? c.data).generation === "fixture-generation",
        ),
    ),
  ).toBe(true);
  await page.getByRole("button", { name: "Close ranges", exact: true }).click();
  await page.getByRole("tab", { name: "Diagnostics", exact: true }).click();
  await page
    .getByRole("button", { name: "Check cache storage", exact: true })
    .click();
  await expect(page.getByText(/Original folder identity verified/)).toHaveCount(
    4,
  );
  await page.screenshot({
    path: info.outputPath("generated-native-cache.png"),
    fullPage: true,
  });
  expect(
    await page.evaluate(
      () => document.documentElement.scrollWidth <= innerWidth,
    ),
  ).toBe(true);
});
test("named source settings preview, retain selections and preserve concurrent changes", async ({
  page,
}, info) => {
  await page.goto(fixture("settings"));
  await expect(
    page.getByRole("combobox", { name: "Source profile", exact: true }),
  ).toBeVisible();
  await page.getByRole("switch", { name: "Movies", exact: true }).click();
  await page.getByRole("switch", { name: "Fixture hub", exact: true }).click();
  await page.locator("summary").filter({ hasText: "Saved selections" }).click();
  await page
    .getByRole("button", { name: "Check saved sources", exact: true })
    .click();
  await expect(
    page.getByText(/No longer advertised by Plex; selection retained/).first(),
  ).toBeVisible();
  await page.locator("summary").filter({ hasText: "Saved selections" }).click();
  await page
    .getByRole("button", { name: "Customize", exact: true })
    .first()
    .click();
  await page.getByRole("spinbutton", { name: "Source item limit" }).fill("25");
  await page
    .getByRole("button", { name: "Preview candidates", exact: true })
    .click();
  await expect(
    page.getByText("Fixture Plex media", { exact: true }),
  ).toBeVisible();
  await page
    .getByRole("button", { name: "Activity and history", exact: true })
    .click();
  await expect(page.getByRole("alertdialog")).toBeVisible();
  await page.getByRole("button", { name: "Keep editing", exact: true }).click();
  await page.evaluate(() => (window.__mock.external = true));
  await page
    .getByRole("button", { name: "Save Smart Prefetch", exact: true })
    .click();
  await expect
    .poll(() =>
      page.evaluate(
        () =>
          window.__mock.calls.filter(
            (c) => c.path === "/api/v1/settings" && c.method === "PATCH",
          ).length,
      ),
    )
    .toBe(1);
  const saved = await page.evaluate(
    () =>
      window.__mock.calls.find(
        (c) => c.path === "/api/v1/settings" && c.method === "PATCH",
      ).data,
  );
  expect(saved.revision).toBe("external");
  expect(saved.changes.providers).toBeUndefined();
  expect(saved.changes.prefetch.connections_per_job).toBe(3);
  expect(await page.evaluate(() => window.__mock.settings.providers[0].name)).toBe("External fixture provider");
  expect(saved.changes.prefetch.plex.policy.movies).toBe(false);
  expect(
    saved.changes.prefetch.plex.sources.find((s) => s.path === "/hubs/fixture").title,
  ).toBe("Fixture hub");
  expect(
    saved.changes.prefetch.plex.sources.find((s) => s.path === "/hubs/fixture").limit,
  ).toBe(25);
  expect(
    saved.changes.prefetch.plex.sources.some(
      (s) => s.path === "/hubs/fixture-unavailable",
    ),
  ).toBe(true);
  expect(
    await page.evaluate(
      () =>
        window.__mock.calls.filter(
          (c) => c.path === "/api/v1/prefetch" && c.method === "POST",
        ).length,
    ),
  ).toBe(0);
  await page.screenshot({
    path: info.outputPath("generated-smart-prefetch-settings.png"),
    fullPage: true,
  });
  expect(
    await page.evaluate(
      () => document.documentElement.scrollWidth <= innerWidth,
    ),
  ).toBe(true);
});
test("Plex library offers exact mapped source actions", async ({
  page,
}, info) => {
  await page.goto(fixture("plex"));
  await expect(
    page.getByRole("button", { name: "Open Fixture Series", exact: true }),
  ).toBeVisible();
  await page.getByRole("button", { name: "Movies", exact: true }).click();
  await page.getByRole("button", { name: "File table", exact: true }).click();
  await expect(
    page.getByRole("table", { name: "Library files" }),
  ).toBeVisible();
  await page.getByRole("button", { name: "Inspect file", exact: true }).click();
  await expect(
    page.getByText("8.0 MB · 4.0 MB cached", { exact: true }),
  ).toBeVisible();
  await page.getByRole("button", { name: "Warm file", exact: true }).click();
  await expect
    .poll(() =>
      page.evaluate(
        () =>
          window.__mock.calls.filter(
            (c) => c.path === "/api/v1/prefetch" && c.method === "POST",
          ).length,
      ),
    )
    .toBe(1);
  expect(
    await page.evaluate(
      () =>
        window.__mock.calls.find(
          (c) => c.path === "/api/v1/prefetch" && c.method === "POST",
        ).data.item,
    ),
  ).toBe("10000000-0000-0000-0000-000000000001");
  await page.screenshot({
    path: info.outputPath("generated-plex-library.png"),
    fullPage: true,
  });
  expect(
    await page.evaluate(
      () => document.documentElement.scrollWidth <= innerWidth,
    ),
  ).toBe(true);
});
test("activity and predictions remain separate from settings", async ({
  page,
}) => {
  await page.goto(fixture("activity"));
  await expect(
    page.getByRole("article", {
      name: "Warming file Fixture warming file",
      exact: true,
    }),
  ).toBeVisible();
  await expect(
    page.getByRole("heading", { name: "Current warming" }),
  ).toBeVisible();
  await expect(
    page.getByRole("switch", { name: "Enable Smart Prefetch", exact: true }),
  ).toHaveCount(0);
  await page.getByRole("button", { name: "Predictions", exact: true }).click();
  await expect(
    page.getByText("Fixture prediction", { exact: true }),
  ).toBeVisible();
});

test("warming filters, grouped history and current coverage match v1 workflows", async ({
  page,
}, info) => {
  await page.goto(fixture("activity"));
  await expect(page.getByRole("article")).toHaveCount(20);
  if (!info.project.name.startsWith("360")) {
    const header = await page
      .getByText("Progress", { exact: true })
      .boundingBox();
    const meter = page.getByRole("progressbar", {
      name: "Current cache coverage Fixture warming file",
      exact: true,
    });
    await expect(meter).toBeVisible();
    const row = await meter.boundingBox();
    expect(header && row && Math.abs(header.x - row.x)).toBeLessThan(2);
    const statusHeader = await page
      .getByText("Status", { exact: true })
      .boundingBox();
    const statusCell = await page
      .getByRole("article", {
        name: "Warming file Fixture warming file",
        exact: true,
      })
      .getByText("Queued", { exact: true })
      .boundingBox();
    expect(
      statusHeader && statusCell && Math.abs(statusHeader.x - statusCell.x),
    ).toBeLessThan(2);
  }

  await page.screenshot({
    path: `test-results/activity-overview-${info.project.name}.png`,
    fullPage: true,
  });
  await page.getByRole("button", { name: "Next", exact: true }).click();
  await expect(page.getByRole("article")).toHaveCount(6);
  await page
    .getByRole("searchbox", { name: "Search warming" })
    .fill("queued file 01");
  await expect(page.getByRole("article")).toHaveCount(1);
  await page
    .getByLabel("Filter warming", { exact: true })
    .selectOption("paused");
  await expect(page.getByRole("article")).toHaveCount(1);
  await page
    .getByRole("button", { name: "Clear filters", exact: true })
    .click();
  await page
    .getByLabel("Filter warming", { exact: true })
    .selectOption("deferred");
  await expect(page.getByRole("article")).toHaveCount(1);
  await page.getByRole("tab", { name: /Warming history/ }).click();
  await expect(page.getByRole("article")).toHaveCount(2);
  await expect(page.getByText("2 runs", { exact: true })).toBeVisible();
  await expect(
    page.getByRole("article").getByText("Fixture named hub", { exact: true }),
  ).toBeVisible();
  await expect(
    page.getByRole("article").getByText("Fixture owner", { exact: true }),
  ).toBeVisible();
  await page
    .getByLabel("Filter warming", { exact: true })
    .selectOption("fully-cached");
  await expect(page.getByRole("article")).toHaveCount(1);
  await expect(
    page.getByText("Fixture fully cached file", { exact: true }),
  ).toBeVisible();
  await page
    .getByLabel("Filter warming", { exact: true })
    .selectOption("partial");
  await expect(page.getByRole("article")).toHaveCount(1);
  await expect(
    page.getByText("Fixture warming file", { exact: true }),
  ).toBeVisible();
  await page.getByLabel("History type").selectOption("gaps");
  await expect(page.getByRole("article")).toHaveCount(2);
  await page
    .getByLabel("Filter outcome reason")
    .selectOption("Source unavailable");
  await expect(page.getByRole("article")).toHaveCount(1);
  await page.screenshot({
    path: `test-results/activity-${info.project.name}.png`,
    fullPage: true,
  });
  await expect
    .poll(() =>
      page.evaluate(() => document.documentElement.scrollWidth <= innerWidth),
    )
    .toBe(true);
});

test("current warming hides files below the configured minimum", async ({
  page,
}) => {
  await page.goto(fixture("activity"));
  await expect(page.getByRole("article")).toHaveCount(20);
  await page.evaluate(async () => {
    const mock = window.__mock;
    const data = mock.queryClient.getQueryData(["prefetch"]);
    mock.queueOverride = data.jobs.map((job, i) => ({
      ...job,
      size: i < 24 ? 99_999_999 : i === 24 ? 100_000_000 : 100_000_001,
      family: i < 24 ? "backfill" : "plex",
      state: "queued",
      next_attempt: 0,
      attribution:
        i < 24
          ? {
              playback: [
                {
                  server: "fixture-server",
                  viewer: "excluded",
                  viewer_name: "Excluded fixture viewer",
                  session: "fixture-session",
                  player: null,
                  observed_at: 1700000000000,
                },
              ],
              policy: null,
            }
          : job.attribution,
    }));
    mock.settings.native_cache.min_file_mb = 100;
    await Promise.all([
      mock.queryClient.invalidateQueries({ queryKey: ["settings"] }),
      mock.queryClient.invalidateQueries({ queryKey: ["prefetch"] }),
    ]);
  });
  await expect(
    page.getByRole("tab", { name: "Activity · 2", exact: true }),
  ).toBeVisible();
  await expect(page.getByRole("article")).toHaveCount(2);
  await expect(
    page.getByText("Fixture queued file 24", { exact: true }),
  ).toBeVisible();
  await expect(
    page.getByText("Fixture queued file 25", { exact: true }),
  ).toBeVisible();
  await expect(
    page
      .getByLabel("Filter source", { exact: true })
      .locator("option")
      .filter({ hasText: "Playback gap fill" }),
  ).toHaveCount(0);
  await expect(
    page
      .getByLabel("Filter viewer", { exact: true })
      .locator("option")
      .filter({ hasText: "Excluded fixture viewer" }),
  ).toHaveCount(0);

  const minimum = async (mb: number) =>
    page.evaluate(async (value) => {
      window.__mock.settings.native_cache.min_file_mb = value;
      await window.__mock.queryClient.invalidateQueries({
        queryKey: ["settings"],
      });
    }, mb);
  await minimum(101);
  await expect(
    page.getByRole("tab", { name: "Activity · 0", exact: true }),
  ).toBeVisible();
  await expect(page.getByRole("article")).toHaveCount(0);
  await expect(
    page.getByText("No matching active jobs", { exact: true }),
  ).toBeVisible();
  await expect(
    page.getByText("0 waiting · 0 deferred", { exact: true }),
  ).toBeVisible();

  await minimum(0);
  await expect(
    page.getByRole("tab", { name: "Activity · 26", exact: true }),
  ).toBeVisible();
  await expect(page.getByRole("article")).toHaveCount(20);
  await page.getByRole("button", { name: "Next", exact: true }).click();
  await expect(page.getByRole("article")).toHaveCount(6);
  await minimum(100);
  // The old second page must clamp after ineligible rows are removed.
  await expect(page.getByRole("article")).toHaveCount(2);
  await page.getByRole("tab", { name: /Warming history/ }).click();
  await expect(page.getByRole("article")).toHaveCount(2);
  await expect(
    page.getByText("Fixture warming file", { exact: true }),
  ).toBeVisible();
  await page.getByLabel("History type").selectOption("gaps");
  await expect(page.getByRole("article")).toHaveCount(2);
  expect(
    await page.evaluate(() =>
      window.__mock.calls.filter((c) => c.method !== "GET"),
    ),
  ).toEqual([]);
  expect(
    await page.evaluate(
      () => document.documentElement.scrollWidth <= innerWidth,
    ),
  ).toBe(true);
});

test("current warming groups gaps and explains foreground waits", async ({ page }) => {
  await page.goto(fixture("activity"));
  await expect(page.getByRole("article").first()).toBeVisible();
  await page.evaluate(async () => {
    const mock = window.__mock;
    const { jobs } = mock.queryClient.getQueryData(["prefetch"]);
    const gap = { ...jobs[0], family: "backfill", verified_bytes: 0,
      ranges: [{ start: 0, end: 1000000 }] };
    mock.queueOverride = [
      gap,
      { ...gap, id: "40000000-0000-4000-8000-000000000293",
        ranges: [{ start: 2000000, end: 3000000 }] },
      { ...gap, id: "40000000-0000-4000-8000-000000000294",
        revision: "different-fixture-revision" },
    ];
    mock.waitingForPlayback = true;
    await mock.queryClient.invalidateQueries({ queryKey: ["prefetch"] });
  });
  await expect(page.getByRole("article")).toHaveCount(2);
  const group = page.getByRole("article").filter({ has: page.getByText("2 gap jobs", { exact: true }) });
  await expect(group.getByText("Waiting for playback", { exact: true })).toBeVisible();
  await expect(group.getByRole("button", { name: "Pause" })).toHaveCount(0);
  await group.getByText("Details · 2 gap jobs", { exact: true }).click();
  await expect(group.getByRole("button", { name: "Pause" })).toHaveCount(2);
  await expect(group.getByText(/2.0 MB–3.0 MB/)).toBeVisible();
  await page.evaluate(async () => {
    window.__mock.waitingForPlayback = false;
    await window.__mock.queryClient.invalidateQueries({ queryKey: ["prefetch"] });
  });
  await expect(group.getByText("Queued", { exact: true })).toBeVisible();
});

test("activity shows current cache coverage even while the attempt waits", async ({ page }) => {
  await page.goto(fixture("activity"));
  const row = page.getByRole("article", { name: "Warming file Fixture warming file", exact: true });
  const meter = row.getByRole("progressbar", { name: "Current cache coverage Fixture warming file" });
  await expect(meter).toHaveAttribute("aria-valuenow", "50");
  await page.evaluate(() => {
    window.__mock.fullWarmingCoverage = true;
    window.__mock.waitingForPlayback = true;
  });
  await page.getByRole("button", { name: "Refresh", exact: true }).click();
  await expect(meter).toHaveAttribute("aria-valuenow", "100");
  await expect(row.getByText("Waiting for playback", { exact: true })).toBeVisible();
  await row.getByText("Details", { exact: true }).click();
  await expect(row.getByText("Attempt progress · 4.0 MB / 8.0 MB verified")).toBeVisible();
});

test("a full-file warm and its playback gap share a current row", async ({ page }) => {
  await page.goto(fixture("activity"));
  await expect(page.getByRole("article").first()).toBeVisible();
  await page.evaluate(async () => {
    const mock = window.__mock;
    const { jobs } = mock.queryClient.getQueryData(["prefetch"]);
    const full = { ...jobs[0], ranges: [{ start: 0, end: jobs[0].size }] };
    const gap = { ...full, family: "backfill", id: "40000000-0000-4000-8000-000000000306",
      ranges: [{ start: 2000000, end: 3000000 }] };
    mock.queueOverride = [
      full, gap,
      { ...gap, id: "40000000-0000-4000-8000-000000000307",
        revision: "different-fixture-revision" },
    ];
    await mock.queryClient.invalidateQueries({ queryKey: ["prefetch"] });
  });
  await expect(page.getByRole("article")).toHaveCount(2);
  const group = page.getByRole("article").filter({ hasText: "Details · 2 jobs" });
  await expect(group).toHaveCount(1);
  await group.getByText("Details · 2 jobs", { exact: true }).click();
  await expect(group.getByRole("button", { name: "Pause" })).toHaveCount(2);
  await expect(group.getByText(/Playback gap fill · .*2.0 MB–3.0 MB/)).toBeVisible();
});

test("warming history retains the original warning and reports verified recovery", async ({
  page,
}) => {
  await page.goto(fixture("activity"));
  await expect(page.getByRole("article").first()).toBeVisible();
  await page.evaluate(async () => {
    const mock = window.__mock;
    const data = mock.queryClient.getQueryData(["prefetch"]);
    const job = { ...data.history[0].job, family: "read", state: "failed", verified_bytes: 4000000,
      reason: "Source read was inconclusive; urgent health check requested" };
    const replacement = "00000000-0000-4000-8000-000000000289";
    mock.historyOverride = [job];
    mock.warmingNames = { [replacement]: "Fixture replacement.mkv" };
    mock.warmingChecks = {
      [job.item]: {
        file_name: "Fixture removed file.mkv",
        checked_at: job.updated_at + 1000,
        result: "missing",
        repair: "replaced",
        verified_repair: false,
      },
    };
    mock.warmingFollowup = {
      ...data.followup,
      entries: [{
        item: job.item,
        status: "replacement",
        replacement_item: replacement,
        warmed_at: null,
        regrab: { stage: "replaced", updated_at: job.updated_at + 1000 },
      }],
    };
    await mock.queryClient.invalidateQueries({ queryKey: ["prefetch"] });
  });
  await page.getByRole("tab", { name: /Warming history/ }).click();
  await page.getByRole("searchbox", { name: "Search warming" }).fill("Fixture removed");
  const row = page.getByRole("article", { name: "Warming file Fixture removed file.mkv" });
  await expect(row.getByText("Warming failed", { exact: true })).toBeVisible();
  await expect(row.getByText("Replacement imported", { exact: true })).toBeVisible();
  await expect(row.getByText(/Source read was inconclusive/)).toBeVisible();
  await expect(row.getByRole("progressbar")).toHaveAttribute("aria-valuenow", "50");
  await row.getByText("Details", { exact: true }).click();
  await expect(row.getByRole("link", { name: "Fixture replacement.mkv" })).toBeVisible();
  await expect(row.getByText(/Replacement fully warmed/)).toHaveCount(0);

  await page.evaluate(async () => {
    const mock = window.__mock;
    mock.warmingFollowup.entries[0].warmed_at = Date.now();
    await mock.queryClient.invalidateQueries({ queryKey: ["prefetch"] });
  });
  await expect(row.getByText(/Replacement fully warmed/)).toBeVisible();
  await page.evaluate(async () => {
    const mock = window.__mock;
    mock.warmingFollowup.stale = true;
    mock.warmingChecks[mock.historyOverride[0].item].repair = "none";
    await mock.queryClient.invalidateQueries({ queryKey: ["prefetch"] });
  });
  await expect(row.getByText("Recovery status awaiting refresh", { exact: true })).toBeVisible();
  await expect(row.getByRole("link", { name: "Fixture replacement.mkv" })).toHaveCount(0);
  await expect(row.getByText(/Replacement fully warmed/)).toHaveCount(0);
});

test("predictions offer search, profile, source and current cache filters", async ({
  page,
}) => {
  await page.goto(fixture("activity"));
  await page.getByRole("button", { name: "Predictions", exact: true }).click();
  await page
    .getByRole("searchbox", { name: "Search predictions" })
    .fill("absent fixture");
  await expect(
    page.getByText("No predictions match these filters."),
  ).toBeVisible();
  await page
    .getByRole("searchbox", { name: "Search predictions" })
    .fill("Fixture prediction");
  await page
    .getByLabel("Filter prediction viewer")
    .selectOption("Fixture owner");
  await page
    .getByLabel("Filter prediction source")
    .selectOption("next_episode");
  await page
    .getByLabel("Filter prediction cache status")
    .selectOption("partial");
  await expect(
    page.getByText("Fixture prediction", { exact: true }),
  ).toBeVisible();
  await page.getByLabel("Filter prediction cache status").selectOption("fully");
  await expect(
    page.getByText("No predictions match these filters."),
  ).toBeVisible();
});

test("coverage filters keep changed revisions unknown and bound metadata concurrency", async ({
  page,
}) => {
  await page.goto(fixture("activity"));
  await expect(
    page.getByRole("heading", { name: "Current warming" }),
  ).toBeVisible();
  await page.evaluate(() => {
    const mock = (window as any).__mock;
    mock.staleCoverage = true;
    mock.historyOverride = Array.from({ length: 26 }, (_, i) => ({
      id: `60000000-0000-0000-0000-${String(i + 1).padStart(12, "0")}`,
      item: `40000000-0000-0000-0000-${String(i + 1).padStart(12, "0")}`,
      revision: "fixture-revision",
      size: 8000000,
      ranges: [{ start: 0, end: 8000000 }],
      priority: 50,
      intent: "10000000-0000-0000-0000-000000000001",
      family: "plex",
      state: "complete",
      created_at: 1700000000000,
      updated_at: 1700000000000,
      expires_at: 1800000000000,
      next_attempt: 0,
      run: 1,
      attempts: 0,
      verified_bytes: 8000000,
      source_bytes: 8000000,
      cached_bytes: 0,
      reason: null,
      automatic_scope: null,
      attribution: { playback: [], policy: null },
    }));
  });
  await page.getByRole("button", { name: "Refresh", exact: true }).click();
  await page.getByRole("tab", { name: /Warming history/ }).click();
  await page
    .getByLabel("Filter warming", { exact: true })
    .selectOption("fully-cached");
  await expect(page.getByText(/Checked 26 files/)).toBeVisible();
  await expect(page.getByRole("article")).toHaveCount(0);
  await page
    .getByLabel("Filter warming", { exact: true })
    .selectOption("unknown");
  await expect(page.getByRole("article")).toHaveCount(20);
  await expect
    .poll(() => page.evaluate(() => (window as any).__mock.coverageMax))
    .toBeLessThanOrEqual(4);
  await page.getByRole("button", { name: "Next", exact: true }).click();
  await expect(page.getByRole("article")).toHaveCount(6);
  await expect(
    page.getByRole("button", { name: "Retry", exact: true }),
  ).toHaveCount(0);
});

test("native cache restores whole-catalogue filters, sorting, paging and range maps", async ({
  page,
}, info) => {
  await page.goto(fixture("cache"));
  await page
    .getByRole("heading", { name: "Original cache storage", exact: true })
    .waitFor();
  await page.getByRole("tab", { name: "Files", exact: true }).click();
  const rows = page
    .getByRole("table", { name: "Cached files", exact: true })
    .getByRole("row")
    .filter({ has: page.getByRole("cell") });
  await expect(rows).toHaveCount(4);
  await page
    .getByLabel("Filter coverage", { exact: true })
    .selectOption("complete");
  await expect(rows).toHaveCount(1);
  await expect(
    page.getByRole("row", { name: "Fixture complete file", exact: true }),
  ).toBeVisible();
  await page
    .getByLabel("Filter coverage", { exact: true })
    .selectOption("empty");
  await expect(rows).toHaveCount(1);
  await expect(
    page.getByRole("row", { name: "Fixture empty file", exact: true }),
  ).toBeVisible();
  await page
    .getByLabel("Filter coverage", { exact: true })
    .selectOption("held");
  await expect(rows).toHaveCount(2);
  const unknown = page.getByRole("row", {
    name: "Fixture unknown hold",
    exact: true,
  });
  await expect(
    unknown.getByRole("button", { name: "Pin", exact: true }),
  ).toBeDisabled();
  await expect(
    unknown.getByRole("button", { name: "Evict", exact: true }),
  ).toBeDisabled();
  await page
    .getByRole("button", { name: "Clear filters", exact: true })
    .click();
  await page.evaluate(() => {
    (window as any).__mock.cachePageSize = 2;
  });
  await page
    .getByRole("button", { name: "Refresh files", exact: true })
    .click();
  await expect(rows).toHaveCount(2);
  await page.getByRole("button", { name: "Next", exact: true }).click();
  await expect(
    page.getByRole("row", { name: "Fixture complete file", exact: true }),
  ).toBeVisible();
  await page.getByLabel("Sort cached files").selectOption("coverage");
  await expect(rows.first()).toHaveAccessibleName("Fixture complete file");
  await page
    .getByLabel("Filter coverage", { exact: true })
    .selectOption("partial");
  await expect(rows).toHaveCount(2);
  await page
    .getByRole("searchbox", { name: "Search cached files" })
    .fill("Fixture cached file");
  await expect(rows).toHaveCount(1);
  await page.getByRole("button", { name: "Ranges", exact: true }).click();
  await expect(
    page.getByRole("img", { name: "1 cached ranges; 1 known gaps" }),
  ).toBeVisible();
  await page.getByText("Known gaps", { exact: true }).click();
  await expect(
    page.getByRole("button", { name: "Verify cached sample", exact: true }),
  ).toBeVisible();
  await page.screenshot({
    path: `test-results/cache-ranges-${info.project.name}.png`,
    fullPage: true,
  });
  await page.getByRole("button", { name: "Close ranges", exact: true }).click();
  await page.evaluate(() => {
    (window as any).__mock.cacheReadOnly = true;
  });
  await page
    .getByRole("button", { name: "Refresh files", exact: true })
    .click();
  await expect(
    page.getByRole("button", { name: "Pin", exact: true }),
  ).toBeDisabled();
  await expect
    .poll(() =>
      page.evaluate(() => document.documentElement.scrollWidth <= innerWidth),
    )
    .toBe(true);
  const last = await page.evaluate(() =>
    (window as any).__mock.calls
      .filter(
        (c: any) =>
          c.path === "/api/v1/native-cache/legacy" && c.method === "GET",
      )
      .at(-1),
  );
  expect(last.query.coverage).toBe("partial");
  expect(last.query.sort).toBe("coverage");
  expect(last.query.search).toBe("Fixture cached file");
});

test("native cache exposes preserved eviction history and service event filters", async ({
  page,
}) => {
  await page.goto(fixture("cache"));
  await page.getByRole("tab", { name: "Evictions", exact: true }).click();
  await expect(
    page.getByText("Fixture evicted file 3", { exact: true }),
  ).toBeVisible();
  await page
    .getByLabel("Filter eviction reason", { exact: true })
    .selectOption("age");
  await page
    .getByLabel("Filter eviction folder", { exact: true })
    .selectOption("fixture-folder-1");
  await expect(
    page.getByText("Fixture evicted file 1", { exact: true }),
  ).toBeVisible();
  await expect(
    page.getByText("Fixture evicted file 3", { exact: true }),
  ).toHaveCount(0);
  await page
    .getByRole("button", { name: "Clear history filters", exact: true })
    .click();
  await page.evaluate(() => {
    (window as any).__mock.evictionPageSize = 1;
  });
  await page
    .getByRole("button", { name: "Latest evictions", exact: true })
    .click();
  await expect(
    page.getByText("Fixture evicted file 3", { exact: true }),
  ).toBeVisible();
  await page
    .getByRole("button", { name: "Older evictions", exact: true })
    .click();
  await expect(
    page.getByText("Fixture evicted file 2", { exact: true }),
  ).toBeVisible();
  await page
    .getByLabel("Filter eviction reason", { exact: true })
    .selectOption("age");
  await expect(
    page.getByText("Fixture evicted file 3", { exact: true }),
  ).toBeVisible();
  await page.getByLabel("Eviction history source").selectOption("current");
  await page
    .getByRole("searchbox", { name: "Search evictions" })
    .fill("fixture-service-generation");
  await page
    .getByLabel("Filter eviction reason", { exact: true })
    .selectOption("legacy:manual");
  await expect(
    page.getByRole("paragraph").filter({ hasText: /^Existing cache: manual$/ }),
  ).toBeVisible();
  await page
    .getByLabel("Filter eviction reason", { exact: true })
    .selectOption("legacy:policy");
  await expect(
    page.getByText("No eviction records match this view."),
  ).toBeVisible();
  expect(
    await page.evaluate(() =>
      (window as any).__mock.calls.filter((c: any) => c.method === "POST"),
    ),
  ).toHaveLength(0);
});

test("native cache folder settings are compact, editable and respect environment locks", async ({
  page,
}, info) => {
  await page.goto(fixture("cache-settings"));
  await expect(
    page.getByRole("heading", { name: "Playback cache", exact: true }),
  ).toBeVisible();
  await expect(
    page.getByRole("progressbar", { name: /fixture-folder-\d cache capacity/ }),
  ).toHaveCount(4);
  await expect(
    page.getByRole("progressbar", {
      name: "fixture-folder-1 cache capacity",
      exact: true,
    }),
  ).toHaveAttribute("aria-valuenow", "42");
  await expect(
    page.getByRole("switch", { name: /Enable native cache/ }),
  ).toBeChecked();
  await expect(page.getByRole("switch", { name: /Recovery mode/ })).toHaveCount(
    0,
  );
  await expect(
    page.getByText("Eviction disabled", { exact: true }),
  ).toHaveCount(4);
  await page.screenshot({
    path: info.outputPath("generated-cache-settings-overview.png"),
    fullPage: true,
  });
  const summary = page
    .locator("summary")
    .filter({ hasText: "fixture-folder-1" });
  await expect(summary).toBeVisible();
  await expect(
    page.getByRole("textbox", { name: "Original folder 1 ID", exact: true }),
  ).toHaveCount(0);
  await summary.click();
  const quota = page.getByRole("spinbutton", {
    name: "Original folder 1 quota",
    exact: true,
  });
  await expect(quota).toHaveValue("100");
  await quota.fill("120");
  expect(
    await page.evaluate(
      () =>
        (window as any).__mock.settings.native_cache.legacy.write.folders[0]
          .quota_bytes,
    ),
  ).toBe(120000000000);
  expect(
    await page.evaluate(
      () => (window as any).__mock.settings.native_cache.legacy.folders[0].path,
    ),
  ).toBe("/fixture/cache1");
  await page.screenshot({
    path: `test-results/cache-settings-${info.project.name}.png`,
    fullPage: true,
  });
  await page.goto(fixture("cache-settings-locked"));
  await page.locator("summary").filter({ hasText: "fixture-folder-1" }).click();
  await expect(
    page.getByRole("spinbutton", {
      name: "Original folder 1 quota",
      exact: true,
    }),
  ).toBeDisabled();
  await expect(
    page.getByRole("switch", { name: /Use existing v1 cache/ }),
  ).toBeDisabled();
  await expect
    .poll(() =>
      page.evaluate(() => document.documentElement.scrollWidth <= innerWidth),
    )
    .toBe(true);
});

test("Plex library restores grouped browsing, filters and full-catalogue pagination", async ({
  page,
}, info) => {
  await page.goto(fixture("plex"));
  await expect(page.getByText("Indexed files", { exact: true })).toBeVisible();
  await page
    .getByRole("button", { name: "Open Fixture Series", exact: true })
    .click();
  await expect(
    page.getByRole("table", { name: "Library files" }),
  ).toBeVisible();
  await page.getByLabel("Season", { exact: true }).fill("2");
  await expect(
    page.getByText("31 matching files", { exact: true }),
  ).toBeVisible();
  await page
    .getByRole("button", { name: "Clear filters", exact: true })
    .click();
  await page.getByRole("button", { name: "File table", exact: true }).click();
  await expect(
    page.getByRole("button", { name: "File table", exact: true }),
  ).toHaveAttribute("aria-pressed", "true");
  await expect(
    page.getByRole("table", { name: "Library files" }),
  ).toBeVisible();
  await page.getByLabel("Rows per page", { exact: true }).selectOption("25");
  await expect(
    page.getByRole("row", { name: "Fixture episode 61", exact: true }),
  ).toHaveCount(0);
  await page.getByLabel("Search media and paths").fill("Fixture episode 61");
  await page
    .getByRole("button", { name: "Apply filters", exact: true })
    .click();
  await expect(
    page.getByRole("row", { name: "Fixture episode 61", exact: true }),
  ).toBeVisible();
  await page
    .getByLabel("Native Cache", { exact: true })
    .selectOption("unavailable");
  await expect(
    page.getByRole("row", { name: "Fixture episode 61", exact: true }),
  ).toBeVisible();
  await page.getByRole("button", { name: "Inspect file", exact: true }).click();
  await expect(
    page.getByText(
      "No exact imported mapping. External files remain available in Plex.",
    ),
  ).toBeVisible();
  await expect(
    page.getByRole("button", { name: "Warm file", exact: true }),
  ).toHaveCount(0);
  await page
    .getByRole("button", { name: "Close file details", exact: true })
    .click();
  await page
    .getByRole("button", { name: "Clear filters", exact: true })
    .click();
  await page
    .getByRole("button", { name: "Grouped browse", exact: true })
    .click();
  await page.screenshot({
    path: info.outputPath("generated-plex-groups.png"),
    fullPage: true,
  });
  expect(
    await page.evaluate(
      () => document.documentElement.scrollWidth <= innerWidth,
    ),
  ).toBe(true);
});

test("cache settings keep changed folder identity separate from running storage", async ({
  page,
}) => {
  await page.goto(fixture("cache-settings"));
  const card = page.getByRole("article").filter({
    has: page.getByRole("heading", { name: "fixture-folder-1", exact: true }),
  });
  await expect(card.getByRole("progressbar")).toHaveAttribute(
    "aria-valuenow",
    "42",
  );
  await card
    .locator("summary")
    .filter({ hasText: "Configure fixture-folder-1" })
    .click();
  await card
    .locator("summary")
    .filter({ hasText: "Folder identity and paths" })
    .click();
  await card
    .getByRole("textbox", { name: "Original folder 1 path", exact: true })
    .fill("/fixture/changed-path");
  await expect(
    card.getByText("Usage unavailable", { exact: true }),
  ).toBeVisible();
  await expect(card.getByRole("progressbar")).toHaveCount(0);
  expect(
    await page.evaluate(
      () =>
        window.__mock.settings.native_cache.legacy.write.folders[0].eviction,
    ),
  ).toBeNull();
  expect(
    await page.evaluate(() =>
      window.__mock.calls.filter((c) => c.method !== "GET"),
    ),
  ).toEqual([]);
});

test("cache settings show unknown storage without hiding editable saved policy", async ({
  page,
}) => {
  await page.goto(fixture("cache-settings-unavailable"));
  await expect(
    page.getByText("Storage unavailable", { exact: true }),
  ).toBeVisible();
  await expect(
    page.getByText("Usage unavailable", { exact: true }),
  ).toHaveCount(4);
  await expect(page.getByRole("progressbar")).toHaveCount(0);
  await page
    .locator("summary")
    .filter({ hasText: "Configure fixture-folder-1" })
    .click();
  await expect(
    page.getByRole("spinbutton", {
      name: "Original folder 1 quota",
      exact: true,
    }),
  ).toHaveValue("100");
  await expect(
    page.getByRole("switch", { name: "Allow eviction", exact: true }),
  ).not.toBeChecked();
  expect(
    await page.evaluate(() =>
      window.__mock.calls.filter((c) => c.method !== "GET"),
    ),
  ).toEqual([]);
});

test("one Library keeps Plex filters and local root, group and page state", async ({
  page,
}, info) => {
  await page.goto(fixture("library-unified"));
  await expect(
    page.getByRole("heading", { name: "Library", exact: true }),
  ).toBeVisible();
  await expect(page.getByRole("heading", { level: 1 })).toHaveCount(1);
  await page.getByRole("button", { name: "Movies", exact: true }).click();
  await page.getByRole("button", { name: "File table", exact: true }).click();
  await page.getByLabel("Search media and paths").fill("Fixture movie");
  await page
    .getByRole("button", { name: "Apply filters", exact: true })
    .click();
  await page
    .getByRole("link", { name: "Plex connections", exact: true })
    .click();
  await expect(
    page.getByRole("link", {
      name: "Connections and path mappings",
      exact: true,
    }),
  ).toHaveAttribute("aria-current", "page");
  await page.getByRole("link", { name: "Browse media", exact: true }).click();
  await expect(page.getByLabel("Search media and paths")).toHaveValue(
    "Fixture movie",
  );
  await page.getByRole("link", { name: "Local files", exact: true }).click();
  await expect(
    page.getByRole("button", { name: "Fixture local-only group", exact: true }),
  ).toBeVisible();
  await page
    .getByRole("combobox", { name: "Library folder", exact: true })
    .click();
  await page
    .getByRole("option", { name: /^\/fixture\/local-secondary/ })
    .click();
  await page
    .getByRole("button", { name: "Fixture local-only group", exact: true })
    .click();
  await expect(
    page.getByRole("link", { name: /Fixture local file 001/ }),
  ).toBeVisible();
  await page.getByRole("button", { name: "Next", exact: true }).click();
  const last = page.getByRole("link", { name: /Fixture local file 101/ });
  await expect(last).toBeVisible();
  await expect(last).toHaveAttribute("href", /\/explorer\?item=/);
  await page.screenshot({
    path: info.outputPath("generated-unified-local-files.png"),
    fullPage: true,
  });
  await page.getByRole("link", { name: "Browse media", exact: true }).click();
  await expect(page.getByLabel("Search media and paths")).toHaveValue(
    "Fixture movie",
  );
  await expect(
    page.getByRole("button", { name: "Movies", exact: true }),
  ).toHaveAttribute("aria-pressed", "true");
  await expect(
    page.getByRole("table", { name: "Library files" }),
  ).toBeVisible();
  const before = await page.evaluate(
    () =>
      window.__mock.calls.filter((c) =>
        c.path.startsWith("/api/v1/library/catalogue"),
      ).length,
  );
  await page.waitForTimeout(5500);
  expect(
    await page.evaluate(
      () =>
        window.__mock.calls.filter((c) =>
          c.path.startsWith("/api/v1/library/catalogue"),
        ).length,
    ),
  ).toBe(before);
  await page.getByRole("link", { name: "Local files", exact: true }).click();
  await expect(
    page.getByRole("combobox", { name: "Library folder", exact: true }),
  ).toContainText("/fixture/local-secondary");
  await expect(
    page.getByRole("link", { name: /Fixture local file 101/ }),
  ).toBeVisible();
  await page.getByRole("button", { name: "Previous", exact: true }).click();
  await expect(
    page.getByRole("link", { name: /Fixture local file 001/ }),
  ).toBeVisible();
  await page.evaluate(() => window.__mock.router.navigate(-1));
  await expect(page.getByLabel("Search media and paths")).toHaveValue(
    "Fixture movie",
  );
  await page.evaluate(() => window.__mock.router.navigate(1));
  await expect(
    page.getByRole("link", { name: /Fixture local file 001/ }),
  ).toBeVisible();
  expect(
    await page.evaluate(() =>
      window.__mock.calls.filter((c) => c.method !== "GET"),
    ),
  ).toEqual([]);
  expect(
    await page.evaluate(
      () => document.documentElement.scrollWidth <= innerWidth,
    ),
  ).toBe(true);
});

test("Library defaults to local files without Plex and keeps explicit Plex setup available", async ({
  page,
}) => {
  await page.goto(fixture("library-no-plex"));
  await expect(
    page.getByRole("button", { name: "Fixture local-only group", exact: true }),
  ).toBeVisible();
  expect(
    await page.evaluate(() =>
      window.__mock.calls.some((c) => c.path.includes("/browse")),
    ),
  ).toBe(false);
  await page.getByRole("link", { name: "Browse media", exact: true }).click();
  await expect(
    page.getByRole("link", {
      name: "Connect Plex and select a server",
      exact: true,
    }),
  ).toBeVisible();
  await page
    .getByRole("link", { name: "Connections and path mappings", exact: true })
    .click();
  await expect(
    page.getByRole("button", { name: "Connect Plex account", exact: true }),
  ).toBeVisible();
});

test("Plex failure does not block local-only files or trigger automatic scans", async ({
  page,
}) => {
  await page.goto(fixture("library-offline"));
  await expect(
    page.getByText("Fixture Plex unavailable", { exact: true }),
  ).toBeVisible();
  await page.getByRole("link", { name: "Local files", exact: true }).click();
  await expect(
    page.getByRole("button", { name: "Fixture local-only group", exact: true }),
  ).toBeVisible();
  expect(
    await page.evaluate(() =>
      window.__mock.calls.filter((c) => c.method !== "GET"),
    ),
  ).toEqual([]);
  await page
    .getByRole("button", { name: "Refresh index", exact: true })
    .click();
  await expect
    .poll(() =>
      page.evaluate(
        () =>
          window.__mock.calls.filter(
            (c) =>
              c.path === "/api/v1/library/catalogue" && c.method === "POST",
          ).length,
      ),
    )
    .toBe(1);
});

test("old Plex bookmarks retain their filters and connection view", async ({
  page,
}) => {
  await page.goto(
    fixture("library-unified") +
      "&entry=" +
      encodeURIComponent(
        "/plex-library?category=movies&view=files&search=Fixture&server=fixture-server#retained",
      ),
  );
  await expect(
    page.getByRole("table", { name: "Library files" }),
  ).toBeVisible();
  expect(
    await page.evaluate(() => {
      const l = window.__mock.router.state.location;
      return {
        path: l.pathname,
        source: new URLSearchParams(l.search).get("source"),
        search: new URLSearchParams(l.search).get("search"),
        hash: l.hash,
      };
    }),
  ).toEqual({
    path: "/library",
    source: "plex",
    search: "Fixture",
    hash: "#retained",
  });
  await page.goto(
    fixture("library-unified") +
      "&entry=" +
      encodeURIComponent("/plex-library?tab=connections&server=fixture-server"),
  );
  await expect(
    page.getByRole("link", {
      name: "Connections and path mappings",
      exact: true,
    }),
  ).toHaveAttribute("aria-current", "page");
  expect(
    await page.evaluate(() =>
      new URLSearchParams(window.__mock.router.state.location.search).get(
        "server",
      ),
    ),
  ).toBe("fixture-server");
});

test("combined media includes local files without Plex matches by default", async ({
  page,
}, info) => {
  await page.goto(fixture("library-unified"));
  await expect(
    page.getByRole("button", { name: "All media", exact: true }),
  ).toHaveAttribute("aria-pressed", "true");
  await expect(
    page.getByText("Fixture unindexed video", { exact: true }).first(),
  ).toBeVisible();
  await page.getByRole("button", { name: "Unmatched", exact: true }).click();
  await expect(
    page.getByText("Fixture unindexed video", { exact: true }).first(),
  ).toBeVisible();
  await expect(page.getByText("Fixture Series", { exact: true })).toHaveCount(
    0,
  );
  await page.screenshot({
    path: info.outputPath("generated-combined-media.png"),
    fullPage: true,
  });
  expect(
    await page.evaluate(() =>
      window.__mock.calls.filter((c) => c.method !== "GET"),
    ),
  ).toEqual([]);
  expect(
    await page.evaluate(
      () => document.documentElement.scrollWidth <= innerWidth,
    ),
  ).toBe(true);
});

test("file names open shared details without leaving Smart Prefetch", async ({ page }) => {
  const errors: string[] = [];
  page.on("pageerror", (error) => errors.push(error.message));
  await page.goto(fixture("activity"));
  const file = page.getByRole("article").first().getByRole("link").first();
  await expect(file).toHaveAttribute("href", /\/explorer\?item=/);
  await file.focus();
  await page.keyboard.press("Enter");
  const dialog = page.getByRole("dialog", { name: "File details", exact: true });
  await expect(dialog.getByRole("heading", { name: "Fixture source.mkv" })).toBeVisible();
  await expect(dialog.getByRole("img", { name: /cached ranges/ })).toBeVisible();
  await expect(dialog.getByText("/fixture/mount/source.mkv", { exact: true })).toBeVisible();
  expect(await page.evaluate(() => window.__mock.calls.filter((c) => c.method !== "GET"))).toEqual([]);
  await dialog.getByRole("button", { name: "Warm file", exact: true }).click();
  await expect(dialog.getByRole("status").filter({ hasText: "File queued for warming." })).toHaveCount(1);
  expect(await page.evaluate(() => window.__mock.calls.filter((c) => c.method === "POST" && c.path === "/api/v1/prefetch").length)).toBe(1);
  expect(await dialog.evaluate((el) => el.scrollWidth <= el.clientWidth)).toBe(true);
  await page.keyboard.press("Escape");
  await expect(dialog).toHaveCount(0);
  await expect(file).toBeFocused();
  await page.getByRole("button", { name: "Predictions", exact: true }).click();
  await page.getByRole("link", { name: "Fixture prediction", exact: true }).click();
  await expect(dialog.getByRole("heading", { name: "Fixture source.mkv" })).toBeVisible();
  expect(errors).toEqual([]);
});

test("file details show missing sources and reject changed sources before warming", async ({ page }) => {
  await page.goto(fixture("activity"));
  const file = page.getByRole("article").first().getByRole("link").first();
  await file.click();
  const dialog = page.getByRole("dialog", { name: "File details", exact: true });
  await expect(dialog.getByRole("button", { name: "Warm file", exact: true })).toBeVisible();
  await page.evaluate(() => { window.__mock.staleCoverage = true; });
  await dialog.getByRole("button", { name: "Warm file", exact: true }).click();
  await expect(dialog.getByText("The source changed. Refresh file details before warming.")).toBeVisible();
  expect(await page.evaluate(() => window.__mock.calls.filter((c) => c.method !== "GET"))).toEqual([]);
  await page.keyboard.press("Escape");
  await page.evaluate(() => { window.__mock.fileDetailsError = true; window.__mock.queryClient.removeQueries({ queryKey: ["file"] }); });
  await file.click();
  await expect(dialog.getByText("File no longer exists")).toBeVisible();
});

test("file details stay open when activity finishes", async ({ page }) => {
  await page.goto(fixture("activity"));
  await page.getByRole("article").first().getByRole("link").first().click();
  const dialog = page.getByRole("dialog", { name: "File details", exact: true });
  await expect(dialog.getByRole("heading", { name: "Fixture source.mkv" })).toBeVisible();
  await page.evaluate(async () => {
    window.__mock.queueOverride = [];
    await window.__mock.queryClient.invalidateQueries({ queryKey: ["prefetch"] });
  });
  await expect(page.getByRole("article")).toHaveCount(0);
  await expect(dialog.getByRole("heading", { name: "Fixture source.mkv" })).toBeVisible();
  await page.keyboard.press("Escape");
  await expect(dialog).toHaveCount(0);
});


test("file details wrap long source and mount paths without overflow", async ({ page }) => {
  await page.goto(fixture("activity"));
  await page.evaluate(() => { window.__mock.longFilePaths = true; });
  await page.getByRole("article").first().getByRole("link").first().click();
  const dialog = page.getByRole("dialog", { name: "File details", exact: true });
  const source = dialog.getByText("/content/fixture/" + "generated-source-path-".repeat(20) + "/source.mkv", { exact: true });
  const mount = dialog.getByText("/fixture/mount/" + "generated-mount-path-".repeat(20) + "/source.mkv", { exact: true });
  await expect(source).toBeVisible();
  await expect(mount).toBeVisible();
  for (const element of [dialog, source, mount]) {
    expect(await element.evaluate((el) => el.scrollWidth <= el.clientWidth + 1)).toBe(true);
  }
  expect(await page.evaluate(() => document.documentElement.scrollWidth <= innerWidth)).toBe(true);
});


test("Library remains usable while slow coverage polls at a bounded interval", async ({ page }) => {
  await page.clock.install();
  await page.goto(fixture("library-coverage"));
  await expect(page.getByRole("button", {name:/^Open /}).first()).toBeVisible();
  await expect(page.getByRole("button", {name:"Refresh library", exact:true})).toBeEnabled();
  const calls = () => page.evaluate(() => window.__mock.calls.filter(c => c.path.includes("/browse")).length);
  const initial = await calls();
  await page.clock.runFor(3000);
  expect(await calls()).toBe(initial);
  await page.clock.runFor(2500);
  expect(await calls()).toBe(initial + 1);
});


test("v2 write preference retains legacy settings and respects environment locks", async ({ page }) => {
  await page.goto(fixture("cache-settings"));
  const before = await page.evaluate(() => JSON.stringify(window.__mock.settings.native_cache.legacy));
  const preference = page.getByRole("switch", { name: "Write new blocks to v2 storage" });
  await expect(preference).not.toBeChecked();
  await preference.click();
  await expect(preference).toBeChecked();
  expect(await page.evaluate(() => window.__mock.settings.native_cache.prefer_native_writes)).toBe(true);
  expect(await page.evaluate(() => JSON.stringify(window.__mock.settings.native_cache.legacy))).toBe(before);
  await page.goto(fixture("cache-settings-locked"));
  await expect(page.getByRole("switch", { name: /Write new blocks to v2 storage/ })).toBeDisabled();
});
