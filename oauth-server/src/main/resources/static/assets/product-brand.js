(() => {
  "use strict";
  const name = typeof window.productBrandName === "string" && window.productBrandName.trim()
    ? window.productBrandName : "Ladzu";
  const text = (template) => template.split("{product}").join(name);
  const apply = (root) => {
    for (const element of root.querySelectorAll("[data-product-text]")) {
      element.textContent = text(element.getAttribute("data-product-text"));
    }
    for (const template of root.querySelectorAll("template")) apply(template.content);
  };
  window.ProductBrand = Object.freeze({ text });
  apply(document);
})();
