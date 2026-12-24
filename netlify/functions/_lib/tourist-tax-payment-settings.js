// Server-owned destination. The browser cannot change the beneficiary used to verify a receipt.
const TOURIST_TAX_BENEFICIARY = 'IMPATTO S.R.L.';
const TOURIST_TAX_IBAN = 'IT53A0709013300010010218743';
function isExpectedTouristTaxReceipt(verification) {
  const extraction = verification?.extraction || {};
  return String(extraction.iban || '').replace(/\s/g,'').toUpperCase() === TOURIST_TAX_IBAN
    && String(extraction.currency || '').trim().toUpperCase() === 'EUR';
}
module.exports = {TOURIST_TAX_BENEFICIARY, TOURIST_TAX_IBAN, isExpectedTouristTaxReceipt};
