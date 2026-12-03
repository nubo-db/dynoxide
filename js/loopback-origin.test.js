import { test } from "node:test";
import assert from "node:assert/strict";

import { originIsAllowed } from "./loopback-origin.js";

test("a request with no Origin is allowed", () => {
  assert.equal(originIsAllowed(undefined), true);
});

test("loopback origins are allowed on any port, over http or https", () => {
  for (const origin of [
    "http://localhost",
    "http://localhost:5173",
    "https://localhost:3000",
    "http://127.0.0.1:8003",
    "http://[::1]:8080",
    "HTTP://LOCALHOST:1",
  ]) {
    assert.equal(originIsAllowed(origin), true, origin);
  }
});

test("every other origin is refused", () => {
  for (const origin of [
    "null",
    "",
    "http://evil.example",
    "http://evil.example:8003",
    "http://localhost.evil.example",
    "http://localhost@evil.example",
    "http://localhost.",
    "http://127.0.0.2",
    "http://localhost:8003/path",
    "http://localhost\nhttp://evil.example",
    "ftp://localhost",
    "file://",
    // Node joins a repeated header into one string.
    "http://localhost, http://evil.example",
    ["http://localhost", "http://evil.example"],
  ]) {
    assert.equal(originIsAllowed(origin), false, String(origin));
  }
});
