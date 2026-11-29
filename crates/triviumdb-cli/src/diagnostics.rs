//! TQL 解析错误诊断渲染：把 `(input, byte_pos, msg)` 渲染为带 caret 的多行错误信息。
//!
//! 同时支持：
//! - **ANSI 渲染**（REPL / 非交互命令）：彩色 caret + 行号
//! - **结构化渲染**（TUI）：返回 `(line_index, col_index, line_text, msg)`，由调用方决定如何画
//!
//! 通用：`byte_pos` 是 `input` 字符串中的字节偏移；超过末尾时被截到末尾。

use colored::Colorize;
use triviumdb::query::tql_lexer::ParseErrorAt;

/// 解析后的诊断信息（行号/列号均为 0 起）。
#[derive(Debug, Clone)]
pub struct Diagnostic {
    /// 0-based 行号
    pub line: usize,
    /// 0-based 列号（按 unicode scalar 计数）
    pub col: usize,
    /// 该行原始文本
    pub line_text: String,
    /// 错误消息
    pub msg: String,
}

impl Diagnostic {
    /// 从 `(input, ParseErrorAt)` 计算诊断；位置自动 clamp 到 input 范围内。
    pub fn from_parse_error(input: &str, err: &ParseErrorAt) -> Self {
        let pos = input.floor_char_boundary(err.byte_pos.min(input.len()));
        let span = triviumdb::error::QuerySpan::at(input, pos).expect("位置已对齐字符边界");
        let prefix = &input[..pos];
        let start = if prefix.ends_with('\r') && input[pos..].starts_with('\n') {
            pos + 1
        } else {
            prefix.rfind(['\r', '\n']).map_or(0, |offset| offset + 1)
        };
        let line_text = input[start..]
            .split(['\r', '\n'])
            .next()
            .unwrap_or_default()
            .to_owned();
        Diagnostic {
            line: span.line - 1,
            col: span.column - 1,
            line_text,
            msg: err.msg.clone(),
        }
    }

    /// 渲染为 ANSI 多行错误信息（REPL / exec 用）。
    ///
    /// 输出形如：
    /// ```text
    /// error: Expected MATCH, got Eof
    ///   --> line 2, col 14
    ///    |
    ///  2 |   WHERE x == 1
    ///    |              ^
    /// ```
    pub fn render_ansi(&self) -> String {
        let line_no = self.line + 1;
        let col_no = self.col + 1;
        let gutter = format!("{line_no:>3}");
        let pad = " ".repeat(gutter.len());
        let caret_indent = " ".repeat(self.col);
        let mut out = String::new();
        out.push_str(&format!("{} {}\n", "error:".red().bold(), self.msg));
        out.push_str(&format!(
            "{}{} line {line_no}, col {col_no}\n",
            pad,
            "-->".cyan()
        ));
        out.push_str(&format!("{} {}\n", pad, "|".cyan()));
        out.push_str(&format!(
            "{} {} {}\n",
            gutter.cyan(),
            "|".cyan(),
            self.line_text
        ));
        out.push_str(&format!(
            "{} {} {}{}\n",
            pad,
            "|".cyan(),
            caret_indent,
            "^".red().bold()
        ));
        out
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn 各类换行下的字节位置映射到相同的字符列() {
        for separator in ["\r", "\r\n", "\n"] {
            let source = format!("首行{separator}甲乙?{separator}末行");
            let unknown = source.find('?').unwrap();
            let diag = Diagnostic::from_parse_error(&source, &ParseErrorAt::new("?", unknown));
            assert_eq!(
                (diag.line, diag.col, diag.line_text.as_str()),
                (1, 2, "甲乙?")
            );
        }
    }
}
