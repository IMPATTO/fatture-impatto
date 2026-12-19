const getCalendar = require('./get-calendar');

exports.handler = async (event) => {
  const query = { ...(event.queryStringParameters || {}) };
  const wantsLive = ['1', 'true'].includes(String(query.fresh || '').trim().toLowerCase())
    || String(query.source || '').trim().toLowerCase() === 'live';
  if (!wantsLive && query.inventoryOnly == null) {
    query.inventoryOnly = '1';
  }
  return getCalendar.handler({
    ...event,
    queryStringParameters: query,
  });
};
