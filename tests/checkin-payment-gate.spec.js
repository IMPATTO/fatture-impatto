const { test, expect } = require('playwright/test');

async function fillStay(page, email) {
  await page.fill('#nome', 'William');
  await page.fill('#cognome', 'Ercolani');
  await page.fill('#email', email);
  await page.fill('#telefono', '+393331112233');
  await page.fill('#checkin', '2026-12-26');
  await page.fill('#checkout', '2026-12-28');
  await page.fill('#numeroPersone', '2');
}

test('standard paid re-entry hides the Stripe pay card until tax is confirmed unpaid', async ({ page }) => {
  await page.goto('/?apt=riccione-tasso-18&mode=checkin&booking_id=97040846&checkin=2026-12-26&checkout=2026-12-28&src=Airbnb', {
    waitUntil: 'domcontentloaded',
  });
  await expect(page.locator('#touristTaxCard')).toBeHidden();
  await expect(page.locator('#authorizeDocumentsBtn')).toBeVisible();
  await expect(page.locator('#touristTaxStripeBtn')).toBeHidden();
});

test('mismatched payment email shows a masked hint and does not invite another payment', async ({ page }) => {
  await page.route('**/.netlify/functions/authorize-public-checkin-documents', async (route) => {
    await route.fulfill({
      status: 409,
      contentType: 'application/json',
      body: JSON.stringify({
        ok: false,
        code: 'PAYMENT_IDENTITY_CHANGED',
        error: 'I dati non coincidono con il pagamento già registrato. Per riprendere usa l’email w***9@gmail.com inserita al pagamento. Non pagare di nuovo.',
        email_hint: 'w***9@gmail.com',
        requirements: { tourist_tax_required: false, documents_authorized: false },
      }),
    });
  });
  await page.goto('/?apt=riccione-tasso-18&mode=checkin&booking_id=97040846&checkin=2026-12-26&checkout=2026-12-28&src=Airbnb', {
    waitUntil: 'domcontentloaded',
  });
  await fillStay(page, 'williamilanista@gmail.com');
  await page.click('#authorizeDocumentsBtn');
  await expect(page.locator('#documentAuthorizationStatus')).toContainText('w***9@gmail.com');
  await expect(page.locator('#touristTaxCard')).toBeHidden();
  await expect(page.locator('#touristTaxStripeBtn')).toBeHidden();
});

test('unpaid verification reveals the pay card only after the server asks for payment', async ({ page }) => {
  await page.route('**/.netlify/functions/authorize-public-checkin-documents', async (route) => {
    await route.fulfill({
      status: 402,
      contentType: 'application/json',
      body: JSON.stringify({
        ok: false,
        code: 'payment_required',
        error: 'Verifica prima il pagamento della tassa di soggiorno, poi carica i documenti.',
        requirements: { tourist_tax_required: true, documents_authorized: false },
        tax_quote: { amount: 14.4, currency: 'EUR' },
      }),
    });
  });
  await page.goto('/?apt=riccione-tasso-18&mode=checkin&booking_id=97040846&checkin=2026-12-26&checkout=2026-12-28&src=Booking.com', {
    waitUntil: 'domcontentloaded',
  });
  await fillStay(page, 'guest@example.com');
  await page.click('#authorizeDocumentsBtn');
  await expect(page.locator('#touristTaxCard')).toBeVisible();
  await expect(page.locator('#touristTaxAmount')).toHaveValue(/14/);
});

test('paid check-in with missing documents unlocks uploads without a portal token', async ({ page }) => {
  await page.route('**/.netlify/functions/authorize-public-checkin-documents', async (route) => {
    await route.fulfill({
      status: 200,
      contentType: 'application/json',
      body: JSON.stringify({
        ok: true,
        document_authorization_token: 'header.signature',
        expires_at: new Date(Date.now() + 20 * 60 * 1000).toISOString(),
        requirements: { tourist_tax_required: false, documents_authorized: true },
        tax_quote: { amount: 14.4, currency: 'EUR' },
        meta: { source_channel_hint: 'booking' },
      }),
    });
  });
  await page.goto('/?apt=apt-e2bfxf_hnqq&mode=checkin&booking_id=96527230&checkin=2026-12-28&checkout=2027-01-06&src=Booking.com', {
    waitUntil: 'domcontentloaded',
  });
  await fillStay(page, 'fonico.papera9n@icloud.com');
  await page.fill('#checkout', '2027-01-06');
  await page.fill('#checkin', '2026-12-28');
  await page.fill('#numeroPersone', '1');
  await page.click('#authorizeDocumentsBtn');
  await expect(page.locator('#checkinPaymentSuccess')).toBeVisible();
  await expect(page.locator('#mainFileInput')).toBeEnabled();
  await expect(page.locator('#touristTaxCard')).toBeHidden();
});
