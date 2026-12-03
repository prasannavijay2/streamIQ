import { expect, test } from "@playwright/test";

test("end-to-end mock-mode feedback pipeline across two browser tabs", async ({
  browser,
  request,
}) => {
  const ctx1 = await browser.newContext();
  const ctx2 = await browser.newContext();
  const page1 = await ctx1.newPage();
  const page2 = await ctx2.newPage();

  const baseUrl = process.env.E2E_BASE_URL || "http://localhost:15173";

  // Open two tabs on Live Stream & Submit Feedback to verify dual-tab WebSocket delivery
  await page2.goto(`${baseUrl}/live`);
  await expect(page2.getByRole("banner").getByText("connected", { exact: true })).toBeVisible();

  await page1.goto(`${baseUrl}/submit-feedback`);
  await expect(page1.getByRole("banner").getByText("connected", { exact: true })).toBeVisible();

  const uniqueMsg = `E2E unfamiliar IP alert lock my sessions immediately (${Date.now()})`;
  await page1.getByLabel(/Customer ID/i).fill("cust-e2e-p13");
  await page1.getByLabel(/Feedback Message/i).fill(uniqueMsg);
  await page1.getByRole("button", { name: /Submit Feedback/i }).click();

  // Wait for all 4 pipeline milestones (Kafka -> WS AI -> PostgreSQL)
  await expect(page1.getByText(/Database persistence confirmed in PostgreSQL/i)).toBeVisible();
  await expect(page1.getByText(/AI analysis received via WebSocket/i)).toBeVisible();

  const eventId = (await page1.locator("section span.font-mono").first().textContent())?.trim();
  expect(eventId).toBeTruthy();

  // Verify second tab received the live event & critical alert
  await expect(page2.getByText(uniqueMsg)).toBeVisible();

  // Verify historical REST API returns the persisted record
  const apiResp = await request.get(`${baseUrl}/api/v1/feedback/${eventId}`);
  expect(apiResp.status()).toBe(200);
  const record = await apiResp.json();
  expect(record.model_name).toBe("mock-deterministic");
  expect(record.priority).toBe("critical");

  // Verify Feedback Explorer & Overview analytics
  await page1.goto(`${baseUrl}/feedback`);
  await expect(page1.getByText(uniqueMsg)).toBeVisible();

  await page1.goto(`${baseUrl}/`);
  await expect(page1.getByText("Total Analyzed")).toBeVisible();

  await ctx1.close();
  await ctx2.close();
});
