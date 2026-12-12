// Browser-level smoke test for the actual self-contained file. No HTTP server.
const assert = require("node:assert/strict")
const { resolve } = require("node:path")
const { pathToFileURL } = require("node:url")
const { chromium } = require("playwright")

async function run() {
  const local = pathToFileURL(resolve(process.argv[2])).href
  const browser = await chromium.launch({ headless: true, executablePath: process.env.CHROME_BIN })
  try {
    for (const width of [1440, 768, 390]) {
      const page = await browser.newPage({ viewport: {width, height: 960}, offline: true })
      const errors = []
      page.on("pageerror", e => errors.push(String(e)))
      page.on("console", msg => { if (msg.type() === "error") errors.push(msg.text()) })
      page.on("request", req => { if (/^https?:/.test(req.url())) errors.push(req.url()) })
      page.setDefaultTimeout(12000)
      await page.goto(local)
      await page.evaluate(() => document.fonts.ready)
      assert.equal(await page.evaluate(() => document.fonts.check("14px Geist")), true)
      const heading = () => page.locator("h1").innerText()
      const fit = async () => {
        const overflow = await page.evaluate(() => document.documentElement.scrollWidth - innerWidth)
        assert.ok(overflow <= 1, String(width) + "px viewport overflows by " + overflow)
      }
      await fit()
      assert.match(await heading(), /count changed/)
      assert.equal(await page.locator(".step").count(),4)
      assert.match(await page.locator("#inspect").innerText(), /Step 4/)
      assert.equal(await page.locator(".effects td.changed").count(), 1)
      assert.match(await page.locator(".effects td.changed").innerText(), /1000-0 · a · 1/)
      if (process.argv[3]) await page.screenshot({path: resolve(process.argv[3], "trace-" + width + ".png")})
      await page.locator(".step").first().click()
      assert.match(await page.locator("#inspect").innerText(), /Step 1/)
      await page.locator("#next").click()
      assert.match(await heading(), /repaired/)
      await fit()
      await page.locator("#next").click()
      await page.locator("#world").selectOption("1")
      assert.equal(await page.locator("#world").inputValue(),"1")
      assert.match(await page.locator("#inspect").innerText(), /Skip the retry/)
      await fit()
      await page.locator("[data-page=uncertain]").click()
      assert.match(await page.locator(".summary").innerText(), /Unsupported/)
      assert.equal(await page.locator(".effects td.changed").count(), 2)
      await page.locator("#world").selectOption("0")
      assert.equal(await page.locator(".effects td.changed").count(), 0)
      await page.locator("[data-policy=safe-retry]").click()
      await page.locator("#world").selectOption("1")
      assert.match(await page.locator(".summary").innerText(), /Pass/)
      assert.match(await page.locator("#inspect").innerText(), /skips the retry/)
      assert.equal(await page.locator(".effects td.changed").count(), 0)
      await fit()
      await page.locator("[data-page=study]").click()
      assert.match(await page.locator("main").innerText(), /3\.125%/)
      assert.equal(await page.locator("tbody tr").count(), 6)
      await fit()
      if (process.argv[3]) await page.screenshot({path: resolve(process.argv[3], "study-" + width + ".png")})
      await page.locator("[data-page=rules]").click()
      await page.locator("summary").first().click()
      assert.ok(await page.locator("details[open] pre").isVisible())
      await fit()
      assert.deepEqual(errors, [])
      await page.close()
      console.log("::notice::Offline viewer passed at " + width + " CSS pixels")
    }
  } finally {
    await browser.close()
  }
}
run().catch(e => {
  console.error("::error file=scripts/viewer.cjs::" + String(e).replace(/[\r\n]/g," ").slice(0,500))
  process.exitCode=1
})
