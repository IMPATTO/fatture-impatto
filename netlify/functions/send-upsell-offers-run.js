/**
 * Chiamata HTTP di send-upsell-offers.
 * Netlify risponde 403 alle richieste dirette verso una function con schedule,
 * quindi le prove singole (dry-run, bookingId, x-internal-key) passano da qui.
 * Questo file non esporta schedule.
 */

const scheduled = require('./send-upsell-offers');

exports.handler = (event, context) => scheduled.handler(event, context);
