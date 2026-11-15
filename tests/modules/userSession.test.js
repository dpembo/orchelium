const User = require('../../models/user');

function storedSession(session) {
  return JSON.parse(JSON.stringify(session));
}

describe('orchestration execute permission', () => {
  test('operator and manager can execute, viewer and the default invite cannot', () => {
    expect(User.ROLE_PRESETS.operator).toContain(User.PERMISSIONS.ORCHESTRATIONS_EXECUTE);
    expect(User.ROLE_PRESETS.manager).toContain(User.PERMISSIONS.ORCHESTRATIONS_EXECUTE);
    expect(User.ROLE_PRESETS.viewer).not.toContain(User.PERMISSIONS.ORCHESTRATIONS_EXECUTE);
    expect(User.DEFAULT_INVITED_PERMISSIONS).not.toContain(User.PERMISSIONS.ORCHESTRATIONS_EXECUTE);
  });
});

describe('session identity', () => {
  test('a public user omits the password hash and tokens', () => {
    const pub = User.toPublicUser({
      username: 'ada',
      email: 'ada@example.com',
      password: 'hash',
      resetPasswordToken: 'reset',
      resetPasswordExpires: 1,
      inviteToken: 'invite',
      inviteExpires: 2,
      isActive: true,
      isSuperAdmin: false,
      permissions: ['Jobs.View'],
    });

    expect(pub.username).toBe('ada');
    expect(pub.email).toBe('ada@example.com');
    expect(pub.permissions).toEqual(['jobs.view']);
    expect(pub.password).toBeUndefined();
    expect(pub.resetPasswordToken).toBeUndefined();
    expect(pub.resetPasswordExpires).toBeUndefined();
    expect(pub.inviteToken).toBeUndefined();
    expect(pub.inviteExpires).toBeUndefined();
  });

  test('a legacy session keeps the username and drops the stored user record', () => {
    const req = {
      session: {
        csrfToken: 'abc',
        user: {
          username: 'ada',
          password: 'hash',
          resetPasswordToken: 'reset',
          inviteToken: 'invite',
          isActive: true,
          permissions: [],
        },
      },
    };

    const publicUser = User.retainSessionIdentity(req);
    const stored = storedSession(req.session);

    expect(publicUser.username).toBe('ada');
    expect(publicUser.password).toBeUndefined();
    expect(stored).toEqual({ csrfToken: 'abc', username: 'ada' });
    expect(req.session.user.username).toBe('ada');
    expect(req.session.user.password).toBeUndefined();
    expect(req.user).toBe(req.session.user);
  });

  test('isAuthenticated reloads the account and does not persist secrets', async () => {
    const original = User.getUserByUsername;
    User.getUserByUsername = async (username) => ({
      username,
      email: 'ada@example.com',
      password: 'hash',
      resetPasswordToken: 'reset',
      isActive: true,
      isSuperAdmin: false,
      permissions: ['jobs.view'],
    });

    try {
      const req = { session: { username: 'ada' }, originalUrl: '/jobs.html' };
      const res = { locals: {}, redirect: jest.fn() };
      const next = jest.fn();

      await User.isAuthenticated(req, res, next);

      expect(next).toHaveBeenCalledWith();
      expect(res.redirect).not.toHaveBeenCalled();
      expect(storedSession(req.session)).toEqual({ username: 'ada' });
      expect(req.session.user.password).toBeUndefined();
      expect(req.session.user.resetPasswordToken).toBeUndefined();
      expect(req.session.user.email).toBe('ada@example.com');
      expect(res.locals.currentUser).toBe(req.session.user);
    } finally {
      User.getUserByUsername = original;
    }
  });

  test('isAuthenticated drops a session when the account is inactive', async () => {
    const original = User.getUserByUsername;
    User.getUserByUsername = async () => ({ username: 'ada', password: 'hash', isActive: false });

    try {
      const req = {
        session: {
          username: 'ada',
          destroy(done) { done(); },
        },
        originalUrl: '/',
      };
      const res = { locals: {}, redirect: jest.fn() };
      const next = jest.fn();

      await User.isAuthenticated(req, res, next);

      expect(next).not.toHaveBeenCalled();
      expect(res.redirect).toHaveBeenCalledWith('/login.html?message=Account+has+been+deactivated');
    } finally {
      User.getUserByUsername = original;
    }
  });
});
