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


test("Every OAuth page brands its own text, including server error pages", () => {
  const staticRoot = path.resolve(__dirname, "../../oauth-server/src/main/resources/static");
  const configured = "Configured <Product> 10%";
  for (const page of ["login.html", "consent.html", "error/4xx.html", "error/5xx.html"]) {
    const html = fs.readFileSync(path.join(staticRoot, page), "utf8");
    const visible = html.replace(/<!--[\s\S]*?-->/g, "").replace(/<[^>]*>/g, "");
    assert.doesNotMatch(visible, /Taska/, page);
    const templates = [...html.matchAll(/data-product-text="([^"]*)"/g)].map(match => match[1]);
    assert.ok(templates.length >= 2, page + " must brand its title and logo");
    const elements = templates.map(node);
    vm.runInNewContext(source, { window: { productBrandName: configured }, document: root(elements) });
    for (const element of elements) {
      assert.ok(element.textContent.includes(configured), page);
      assert.doesNotMatch(element.textContent, /Taska|Ladzu/, page);
    }
    const configuration = html.indexOf('<script src="/assets/product-name.js" defer>');
    const renderer = html.indexOf('<script src="/assets/product-brand.js" defer>');
    assert.ok(configuration >= 0 && renderer > configuration, page + " must load configuration first");
  }
});
