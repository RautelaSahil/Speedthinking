"""Compatibility entry point for the original fixture command."""
if __name__ == "__main__":
    import runpy
    runpy.run_module("examples.festival_shop.capture", run_name="__main__")
