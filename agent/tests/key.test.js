const { padStringTo256Bits } = require('../../shared/keyMaterial');

describe('agent encryption key', () => {
  const previousKey = process.env.ORCHELIUM_ENCRYPTION_KEY;
  const previousEnforce = process.env.ORCHELIUM_KEY_ENFORCE;

  afterEach(() => {
    if (previousKey === undefined) delete process.env.ORCHELIUM_ENCRYPTION_KEY;
    else process.env.ORCHELIUM_ENCRYPTION_KEY = previousKey;
    if (previousEnforce === undefined) delete process.env.ORCHELIUM_KEY_ENFORCE;
    else process.env.ORCHELIUM_KEY_ENFORCE = previousEnforce;
    jest.resetModules();
  });

  function load() {
    jest.resetModules();
    return {
      runtime: require('../src/runtime'),
      key: require('../src/key'),
    };
  }

  test('leaves the hub key empty when the environment variable is unset', () => {
    delete process.env.ORCHELIUM_ENCRYPTION_KEY;
    process.env.ORCHELIUM_KEY_ENFORCE = 'strict';
    const exitSpy = jest.spyOn(process, 'exit').mockImplementation(() => {
      throw new Error('exit');
    });

    const { runtime, key } = load();
    expect(key.loadEncryptionKey()).toBeNull();
    expect(runtime.enckey).toBeNull();
    expect(exitSpy).not.toHaveBeenCalled();
    exitSpy.mockRestore();
  });

  test('loads ORCHELIUM_ENCRYPTION_KEY when it is set', () => {
    process.env.ORCHELIUM_ENCRYPTION_KEY = '  hub-secret  ';
    const { key } = load();
    expect(key.loadEncryptionKey()).toEqual(padStringTo256Bits('hub-secret'));
  });
});
