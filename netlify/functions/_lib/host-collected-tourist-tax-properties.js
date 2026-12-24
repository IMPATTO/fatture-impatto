'use strict';

// Imposta di soggiorno — rule from Marco, 27/11/2026 20:41, narrowed 28/11/2026:
// every guest on every channel (Booking, direct, Airbnb, others) pays via Stripe on the
// check-in portal. The ONLY exception: Airbnb bookings at properties in the comuni where
// Airbnb really collects and remits the tax: Rimini (incl. Viserba, Viserbella, Rivazzurra,
// Miramare) and Cattolica. Verified 28/11/2026 on 1,200+ Beds24 bookings: Airbnb tax lines
// exist only for Cattolica (93/93 stays) and Rimini (28/28); none in Riccione (21 stays),
// Misano (8) or Gabicce (2). Misano's Comune also states it has no agreement with Airbnb.
// (Constant name kept for compatibility; it now holds Rimini + Cattolica only.)
// Unknown or missing property IDs are treated as host-collected (Stripe).
// When a new property in the provincia di Rimini is added, add its Beds24 property ID here.
const AIRBNB_COLLECTED_RIMINI_PROPERTY_IDS = new Set([
  '324361', // Rimini - Via Lagomaggio 60 Trilocale
  '324548', // Viserbella (Rimini) - Via Massimiliano Grazia
  '324584', // Cattolica - Via Amalfi 5 Balcone
  '324589', // Cattolica - Via Bovio 3
  '324615', // Cattolica - Via Amalfi 5 Cortile
  '324617', // Cattolica - Via Cremona 2 int. 2
  '324630', // Cattolica - Via Venezia 7 Cortile
  '324636', // Cattolica - Via Verdi 29
  '324637', // Cattolica - Via Mazzini 169
  '324648', // Cattolica - Via Zara 24
  '324674', // Miramare (Rimini) - Via Lugano 41
  '324704', // Cattolica - Via Rasi Spinelli 2
  '324716', // Cattolica - Via Venezia 7 Fronte Strada
  '324729', // Cattolica - Via Donizetti 13
  '324746', // Viserba (Rimini) - Via Giuliano Dati 35
  '324747', // Viserba (Rimini) - Via Giuliano Dati 33
  '324748', // Cattolica - Via Venezia 9
  '324751', // Cattolica - Via Fiume 37
  '324752', // Rivazzurra (Rimini) - Viale Bergamo 23
  '324753', // Miramare (Rimini) - Residence Villa Margherita
  '324757', // Cattolica - Via Cesare Battisti 51
  '324764', // Cattolica - Via Bovio 25
  '324765', // Cattolica - Via Cremona 2 int. 1
  '327251', // Rimini - Via Lagomaggio 60 Monolocale
  '329765', // Cattolica - Via Carducci 19
  '335435', // Rimini - Viale Ramusio 2
  '335751', // Rimini - Viale Zuara 10B
  '342611', // Rimini - Via Lucinico 39
  '367266', // Cattolica - Via Massarenti 10 Sopra
  '367679', // Cattolica - Via Massarenti 10 Sotto
]);

// Reviewed property IDs used by the municipal fallbacks (when Beds24 has no tax line).
const APARTMENT_ID_TO_PROPERTY_ID = {
  '75fc773d-eacb-4a04-b965-3daff9c89c38': '329763',
  '28bc1ae6-ec32-439e-9b9b-cffe59e77ea3': '356685',
  '34a29327-4313-4761-ac31-49224b88e3b2': '324726',
  'a9ad3351-4e32-4555-b07b-31c4420df230': '324735',
  'f39179bc-7090-4b87-87b5-9314fd985335': '336124',
  '3854babf-ff89-4cb9-8111-07844a3b73a7': '360340',
  'dd332bdf-8203-47b6-ad77-26b2df285481': '369583',
  '8de0a4e2-61ca-4b08-836d-342311b4ac60': '374244',
  'e770df54-a9f2-4299-b710-c335bc05e833': '369126',
};

// Gabicce Mare: tax applies only to nights from 1 April to 30 September (Marco 28/11/2026,
// Comune di Gabicce Mare: "dal 01 Aprile al 30 Settembre"), up to 7 consecutive nights.
// 329766 Via Macchiavelli, 329762 Via Emanuele Filiberto 9,
// 375781 Via Bellavista 5 Piano Primo, 375782 Via Bellavista 5 Piano Rialzato.
const SEASONAL_TAX_PROPERTY_IDS = new Set(['329766', '329762', '375781', '375782']);

function text(value) {
  return String(value ?? '').trim();
}

function airbnbCollectsTouristTax(propertyId) {
  return AIRBNB_COLLECTED_RIMINI_PROPERTY_IDS.has(text(propertyId));
}

// Kept for existing callers: true = we collect via Stripe even on Airbnb.
function hostCollectsTouristTaxOnAirbnb(propertyId) {
  return !airbnbCollectsTouristTax(propertyId);
}

// Taxable nights (first 7 nights of the stay, only those between 1 April and 30 September).
function gabicceTaxableNights(arrival, departure) {
  const start = Date.parse(text(arrival) + 'T00:00:00Z'), end = Date.parse(text(departure) + 'T00:00:00Z');
  if (!Number.isFinite(start) || !Number.isFinite(end) || end <= start) return null;
  let counted = 0, taxable = 0;
  for (let night = start; night < end && counted < 7; night += 86400000, counted++) {
    const md = new Date(night).toISOString().slice(5, 10);
    if (md >= '04-01' && md <= '09-30') taxable++;
  }
  return taxable;
}

// true = the stay has no taxable night, so nothing is due (no Stripe link, no payment).
function isSeasonalTouristTaxProperty(propertyId) {
  return SEASONAL_TAX_PROPERTY_IDS.has(text(propertyId));
}

// true = the stay has no taxable night, so nothing is due (no Stripe link, no payment).
function touristTaxNotDue(propertyId, arrival, departure) {
  return isSeasonalTouristTaxProperty(propertyId) && gabicceTaxableNights(arrival, departure) === 0;
}

function resolveReviewedPropertyId(apartmentId, live) {
  const fromLive = text(live && live.propertyId);
  if (fromLive) return fromLive;
  return APARTMENT_ID_TO_PROPERTY_ID[text(apartmentId)] || '';
}

module.exports = {
  AIRBNB_COLLECTED_RIMINI_PROPERTY_IDS,
  APARTMENT_ID_TO_PROPERTY_ID,
  airbnbCollectsTouristTax,
  gabicceTaxableNights,
  isSeasonalTouristTaxProperty,
  touristTaxNotDue,
  hostCollectsTouristTaxOnAirbnb,
  resolveReviewedPropertyId,
};
