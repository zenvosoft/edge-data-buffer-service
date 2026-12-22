"use strict";
document.addEventListener("submit", (event) => {
  const form = event.target;
  const question = form.dataset.confirm;
  if (question && !window.confirm(question)) {
    event.preventDefault();
    return;
  }
  // Block double submission of write forms.
  if (form.method === "post") {
    if (form.dataset.sent) {
      event.preventDefault();
      return;
    }
    form.dataset.sent = "1";
    // Allow another try when the request fails and the page stays open.
    setTimeout(() => delete form.dataset.sent, 8000);
  }
});
window.addEventListener("pageshow", () => {
  document.querySelectorAll("form[data-sent]").forEach((form) => delete form.dataset.sent);
});
document.addEventListener("click", (event) => {
  const toggle = event.target.closest(".menu-toggle");
  if (toggle) {
    const open = document.body.classList.toggle("menu-open");
    toggle.setAttribute("aria-expanded", String(open));
  }
  if (event.target.closest("[data-print]")) window.print();
});
// An element with id and data-refresh="SECONDS" is reloaded in place.
document.querySelectorAll("[id][data-refresh]").forEach((element) => {
  const id = element.id;
  const seconds = Math.max(2, Number(element.dataset.refresh) || 15);
  setInterval(async () => {
    const current = document.getElementById(id);
    if (!current || document.hidden || current.contains(document.activeElement)) return;
    try {
      const response = await fetch(location.href, { credentials: "same-origin", headers: { "X-Refresh": "1" } });
      if (response.redirected) {
        location.reload();
        return;
      }
      if (!response.ok) throw new Error(String(response.status));
      const page = new DOMParser().parseFromString(await response.text(), "text/html");
      const fresh = page.getElementById(id);
      if (fresh) current.replaceWith(fresh);
      document.body.classList.remove("offline");
    } catch {
      document.body.classList.add("offline");
    }
  }, seconds * 1000);
});
