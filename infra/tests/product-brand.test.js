const test = require("node:test");
const assert = require("node:assert/strict");
const fs = require("node:fs");
const path = require("node:path");
const vm = require("node:vm");

const source = fs.readFileSync(path.resolve(__dirname,
  "../../oauth-server/src/main/resources/static/assets/product-brand.js"), "utf8");

function node(template) {
  return {
    textContent: "",
    getAttribute: () => template,
    set innerHTML(_) { throw new Error("Brand must be assigned as text"); },
  };
}

function root(nodes, templates = []) {
  return { querySelectorAll: (selector) => selector === "template" ? templates : nodes.filter(node => node.getAttribute("data-product-text") !== null) };
}

test("OAuth brand renders markup as text, including terminal-card templates", () => {
  const title = node("Sign in to {product}");
  const terminal = node("{product} could not finish connecting the app");
  const userName = { textContent: "Taska migration <script>user data</script>", getAttribute: () => null };
  const brand = 'A&B <Lab> 10% "Юникод"; window.unwanted = true;';
  const window = {};
  const context = vm.createContext({ window, document: root([title, userName], [{ content: root([terminal]) }]) });
  vm.runInContext("window.productBrandName = " + JSON.stringify(brand) + ";", context);
  vm.runInContext(source, context);
  assert.equal(title.textContent, "Sign in to " + brand);
  assert.equal(terminal.textContent, brand + " could not finish connecting the app");
  assert.equal(window.ProductBrand.text("Connect to {product}"), "Connect to " + brand);
  assert.equal(userName.textContent, "Taska migration <script>user data</script>");
  assert.equal(window.unwanted, undefined);
});

test("OAuth page has a usable default before configuration is available", () => {
  const title = node("Connect to {product}");
  vm.runInNewContext(source, { window: {}, document: root([title]) });
  assert.equal(title.textContent, "Connect to Ladzu");
});
