"""Verify that the initial screen does not load data-processing helpers."""

import builtins
import pathlib
import sys
import unittest
from unittest.mock import Mock, patch


APP = pathlib.Path(__file__).resolve().parents[1] / "app.py"


class StopRun(Exception):
    pass


class DataImportReached(Exception):
    pass


class StartupLightweightTest(unittest.TestCase):
    def execute_app(self, pressed):
        st = Mock()
        st.checkbox.side_effect = lambda label, value=False: value
        st.text_input.side_effect = lambda label, value="": value
        st.button.return_value = pressed
        st.stop.side_effect = StopRun
        attempted = []
        original_import = builtins.__import__

        def track_import(name, *args, **kwargs):
            if name.split(".")[0] in {"pandas", "requests", "bs4"}:
                attempted.append(name)
                raise DataImportReached(name)
            return original_import(name, *args, **kwargs)

        code = compile(APP.read_text(encoding="utf-8"), str(APP), "exec")
        with patch.dict(sys.modules, {"streamlit": st}), patch(
            "builtins.__import__", side_effect=track_import
        ):
            with self.assertRaises(DataImportReached if pressed else StopRun):
                exec(code, {"__name__": "__main__"})
        return st, attempted

    def test_initial_screen_skips_data_imports(self):
        st, attempted = self.execute_app(False)
        self.assertEqual(attempted, [])
        st.title.assert_called_once()
        st.button.assert_called_once_with("取得して表示")
        st.info.assert_called_once()
        st.stop.assert_called_once()
        self.assertEqual(st.text_input.call_count, 3)

    def test_fetch_button_reaches_data_imports(self):
        st, attempted = self.execute_app(True)
        self.assertEqual(attempted, ["pandas"])
        st.stop.assert_not_called()


if __name__ == "__main__":
    unittest.main()
