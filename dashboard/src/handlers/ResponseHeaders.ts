/**
 * The headers that say what a response is, in one place for the handler's responses and origin verification's.
 *
 * JSON always names its charset. Deployed, the sign-in's viewer-response edge function (shibboleth-sp-at-edge) turns a
 * Content-Type of exactly `application/json` into `text/html`, and a browser opening such a route would then run any
 * markup in it (the audit trail, for one, holds text its users typed). With the charset the type passes as it is.
 * `nosniff` keeps a browser from guessing another type than the one given.
 */
const NO_SNIFFING = { 'X-Content-Type-Options': 'nosniff' };

export const JSON_HEADERS = { 'Content-Type': 'application/json; charset=utf-8', ...NO_SNIFFING };
export const HTML_HEADERS = { 'Content-Type': 'text/html; charset=utf-8', ...NO_SNIFFING };
