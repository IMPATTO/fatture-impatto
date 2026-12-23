const PLATFORM_ALIAS_RE = /@(guest\.booking\.com|guest\.airbnb\.com|messages\.homeaway\.com|m\.expediapartnercentral\.com)$/i;

function isRealGuestEmail(email) {
  const value = String(email || '').trim().toLowerCase();
  if (!value || !/^[^\s@]+@[^\s@]+\.[^\s@]+$/.test(value)) return false;
  return !PLATFORM_ALIAS_RE.test(value);
}

async function sendUpsellOfferEmail({ to, subject, text }) {
  const recipient = String(to || '').trim();
  if (!isRealGuestEmail(recipient)) {
    return { ok: false, skipped: true, reason: 'invalid_or_alias_email' };
  }
  const apiKey = String(process.env.RESEND_API_KEY || '').trim();
  if (!apiKey) {
    return { ok: false, skipped: true, reason: 'email_unconfigured' };
  }
  const from = String(process.env.UPSELL_EMAIL_FROM || process.env.EMAIL_FROM || 'Il Lupo Affitta <info@impatto.srl>').trim();
  const replyTo = String(process.env.UPSELL_EMAIL_REPLY_TO || 'info@impatto.srl').trim();

  const response = await fetch('https://api.resend.com/emails', {
    method: 'POST',
    headers: {
      Authorization: `Bearer ${apiKey}`,
      'Content-Type': 'application/json',
    },
    body: JSON.stringify({
      from,
      to: [recipient],
      reply_to: replyTo,
      subject: String(subject || 'Il Lupo Affitta'),
      text: String(text || ''),
    }),
  });
  const payload = await response.json().catch(() => ({}));
  return {
    ok: response.ok,
    status: response.status,
    id: payload?.id || null,
    error: response.ok ? '' : String(payload?.message || payload?.error || `HTTP ${response.status}`),
  };
}

module.exports = {
  isRealGuestEmail,
  sendUpsellOfferEmail,
};
