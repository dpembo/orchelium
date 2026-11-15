const { padStringTo256Bits } = require('../../shared/keyMaterial');
const runtime = require('./runtime');
const { debug, DEBUG_LEVEL } = require('./log');

/**
 * Load a hub encryption key only when ORCHELIUM_ENCRYPTION_KEY is set.
 * A current agent verifies commands with AGENT_TOKEN and does not need this.
 * An unset variable leaves enckey empty. It is not treated as CHANGEIT, and
 * ORCHELIUM_KEY_ENFORCE is ignored here.
 */
function initializeEncryptionKey() {
  const key = typeof process.env.ORCHELIUM_ENCRYPTION_KEY === 'string'
    ? process.env.ORCHELIUM_ENCRYPTION_KEY.trim()
    : '';

  if (!key) return null;

  debug(DEBUG_LEVEL.INFO, 'Hub encryption key loaded from ORCHELIUM_ENCRYPTION_KEY');
  return padStringTo256Bits(key);
}

function loadEncryptionKey() {
  runtime.enckey = initializeEncryptionKey();
  return runtime.enckey;
}

module.exports = { initializeEncryptionKey, loadEncryptionKey };
