/* Native disclosure semantics retain links and keyboard navigation without JS. */
(() => {
  const close = (switcher, restoreFocus) => {
    if (!switcher.open) return;
    switcher.open = false;
    if (restoreFocus) switcher.querySelector("summary").focus();
  };
  document.querySelectorAll("[data-sdk-switcher]").forEach((switcher) => {
    switcher.addEventListener("keydown", (event) => {
      if (event.key === "Escape" && switcher.open) {
        event.preventDefault();
        close(switcher, true);
      }
    });
    document.addEventListener("click", (event) => {
      if (!switcher.contains(event.target)) close(switcher, false);
    });
  });

  document.querySelectorAll('.md-header__option label[for^="__palette_"]').forEach((control) => {
    control.setAttribute("role", "button");
    control.setAttribute("aria-label", control.title);
    control.tabIndex = 0;
    control.addEventListener("keydown", (event) => {
      if (event.key === "Enter" || event.key === " ") {
        event.preventDefault();
        // Material also handles Enter globally; one activation changes the theme once.
        event.stopPropagation();
        control.click();
        requestAnimationFrame(() => {
          document.querySelector('.md-header__option input:checked')?.nextElementSibling?.focus();
        });
      }
    });
  });

})();
