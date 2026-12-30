const VPS_ORIGIN = "http://193.148.57.45.sslip.io:8089";
const EXPECTED_BODY = "1banan";

export default {
  async fetch(request) {
    const url = new URL(request.url);
    const path = url.pathname.replace(/\/+$/, "") || "/";

    if (path === "/test") {
      if (url.searchParams.get("cc") === "1") {
        const cc = (request.cf?.country || request.headers.get("cf-ipcountry") || "XX").toUpperCase();
        return new Response(`${EXPECTED_BODY}:${cc}`, {
          status: 200,
          headers: { "content-type": "text/plain; charset=utf-8" },
        });
      }
      return new Response(EXPECTED_BODY, {
        status: 200,
        headers: { "content-type": "text/plain; charset=utf-8" },
      });
    }

    if (path === "/proxy") {
      const target = `${VPS_ORIGIN}/proxy${url.search}`;
      return fetch(target, {
        method: request.method,
        headers: { "user-agent": request.headers.get("user-agent") || "cf-proxy" },
      });
    }

    return new Response("Not Found", { status: 404 });
  },
};
