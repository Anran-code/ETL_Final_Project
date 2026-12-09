"use strict";
function item(tag, text) {
  const element = document.createElement(tag);
  element.textContent = text;
  return element;
}
function definition(parent, title, value) {
  const details = document.createElement("details");
  details.append(item("summary", title), item("pre", JSON.stringify(value, null, 2)));
  parent.append(details);
}
async function loadDocs() {
  const paths = document.getElementById("api-paths");
  try {
    const response = await fetch("/openapi.json");
    if (!response.ok) throw new Error("OpenAPI unavailable");
    const schema = await response.json();
    paths.replaceChildren();
    for (const [path, methods] of Object.entries(schema.paths)) {
      for (const [method, operation] of Object.entries(methods)) {
        if (!["get", "post", "put", "patch", "delete", "options", "head"].includes(method)) continue;
        const section = document.createElement("section");
        section.append(item("h2", `${method.toUpperCase()} ${path}`));
        if (operation.summary) section.append(item("p", operation.summary));
        if (operation.description) section.append(item("p", operation.description));
        definition(section, "参数、请求体与响应", operation);
        paths.append(section);
      }
    }
    for (const [name, value] of Object.entries(schema.components?.schemas || {})) {
      definition(document.getElementById("api-schemas"), name, value);
    }
  } catch (_) {
    paths.textContent = "接口定义暂不可用，请打开上方 OpenAPI 链接查看。";
  }
}
loadDocs();
