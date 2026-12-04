from __future__ import annotations

import tempfile
import unittest
from pathlib import Path

try:
    from tools.check_abort_subscriptions import scan_paths
except ModuleNotFoundError:
    from check_abort_subscriptions import scan_paths

REASON = "const std::optional<std::exception_ptr>&"


class AbortSubscriptionsTest(unittest.TestCase):
    def write(self, root: Path, relative: str, content: str) -> None:
        destination = root / relative
        destination.parent.mkdir(parents=True, exist_ok=True)
        with destination.open("w", encoding="utf-8", newline="") as source:
            source.write(content)

    def test_refuses_a_callback_that_takes_no_reason(self) -> None:
        with tempfile.TemporaryDirectory() as directory:
            root = Path(directory)
            self.write(
                root,
                "src/component/owner.cc",
                "auto a = runtime::subscribe(source, [this] noexcept { f(); });\n"
                "auto b = runtime::subscribe(\n"
                "  source, [this]() noexcept { f(); });\n"
                f"auto c = runtime::subscribe(source, [this]({REASON}) noexcept {{}});\n",
            )
            self.write(
                root,
                "src/component/tests/owner_test.cc",
                "auto d = source.subscribe([&] noexcept { ++seen; });\n"
                f"auto e = source.subscribe([&]({REASON}) noexcept {{ ++seen; }});\n",
            )
            self.assertEqual(
                scan_paths(root, [Path("src")], allowed_rules={}),
                [
                    "src/component/owner.cc:1: abort callback that takes no reason",
                    "src/component/owner.cc:2: abort callback that takes no reason",
                    "src/component/tests/owner_test.cc:1: "
                    "abort callback that takes no reason",
                ],
            )

    def test_production_subscribes_only_through_the_helper(self) -> None:
        with tempfile.TemporaryDirectory() as directory:
            root = Path(directory)
            body = (
                f"auto a = source.subscribe([this]({REASON}) noexcept {{}});\n"
                f"auto b = holder->subscribe([this]({REASON}) noexcept {{}});\n"
                "auto c = source.subscribe(std::move(callback));\n"
            )
            self.write(root, "src/component/owner.h", body)
            self.write(root, "src/component/testing/support.h", body)
            violations = scan_paths(root, [Path("src")], allowed_rules={})
            self.assertEqual(
                violations,
                [
                    f"src/component/owner.h:{line}: "
                    "abort subscription outside runtime::subscribe"
                    for line in (1, 2, 3)
                ],
            )
            self.assertEqual(
                scan_paths(
                    root,
                    [Path("src")],
                    allowed_rules={
                        "src/component/owner.h": {
                            "abort subscription outside runtime::subscribe": 3
                        }
                    },
                ),
                [],
            )

    def test_sees_template_arguments_and_a_void_parameter_list(self) -> None:
        with tempfile.TemporaryDirectory() as directory:
            root = Path(directory)
            self.write(
                root,
                "src/component/owner.cc",
                "auto a = source.subscribe<callback_type>(callback);\n"
                "auto b = source.template subscribe<callback_type>(callback);\n"
                "auto c = holder->template subscribe<\n"
                "  std::function<void()>>(callback);\n",
            )
            self.write(
                root,
                "src/component/tests/owner_test.cc",
                "auto d = source.subscribe([&](void) noexcept { ++seen; });\n"
                "auto e = source.subscribe<decltype(f)>([&] noexcept {});\n"
                "auto g = source.subscribe([&]( void ) noexcept {});\n",
            )
            self.assertEqual(
                scan_paths(root, [Path("src")], allowed_rules={}),
                [
                    f"src/component/owner.cc:{line}: "
                    "abort subscription outside runtime::subscribe"
                    for line in (1, 2, 3)
                ]
                + [
                    f"src/component/tests/owner_test.cc:{line}: "
                    "abort callback that takes no reason"
                    for line in (1, 2, 3)
                ],
            )

    def test_ignores_comments_strings_and_other_brackets(self) -> None:
        with tempfile.TemporaryDirectory() as directory:
            root = Path(directory)
            self.write(
                root,
                "src/component/owner.cc",
                "// source.subscribe([this] noexcept {});\n"
                'const char* text = "subscribe([] noexcept {})";\n'
                "auto a = runtime::subscribe(\n"
                "  sources[slot],\n"
                f"  [owner = table[0], token]({REASON}) noexcept {{\n"
                "      owner->abort(token);\n"
                "  });\n",
            )
            self.assertEqual(scan_paths(root, [Path("src")], allowed_rules={}), [])


if __name__ == "__main__":
    unittest.main()
