// Whether an `Origin` header value names a page served from this machine.
//
// The HTTP bridge serves the DynamoDB protocol with no authentication, as the
// native server does, so it applies the native server's default rule to
// browser pages: `http` or `https`, host `localhost`, `127.0.0.1` or `[::1]`,
// any port. The host is compared as text and never resolved.

const LOOPBACK_ORIGIN = /^https?:\/\/(localhost|127\.0\.0\.1|\[::1\])(:\d{1,5})?$/i;

/**
 * @param {string | string[] | undefined} origin The request's `Origin` header.
 * @returns {boolean} True when there is no `Origin`, or it is a loopback one.
 */
export function originIsAllowed(origin) {
  if (origin === undefined) return true;
  return typeof origin === "string" && LOOPBACK_ORIGIN.test(origin);
}
