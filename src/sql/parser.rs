//! Parse only keyed SELECTs. Borrow fields from the input until the entire
//! script is checked. Parentheses consume a counter, never a recursion frame.

use std::mem::size_of;

use crate::catalog::{Catalog, ComponentId, LogicalType};

use super::api::{ReadError, ReadOptions, ReadResource};

const MAX_SCRIPT_BYTES: usize = 16 * 1024;
const MAX_COLUMNS: usize = 32;
const MAX_DEPTH: usize = 16;
const MAX_STATEMENTS: usize = 32;

pub(super) struct Selection<'a> {
    names: [&'a str; MAX_COLUMNS],
    width: usize,
    pub(super) statements: usize,
}

impl<'a> Selection<'a> {
    pub(super) fn names(&self) -> &[&'a str] {
        &self.names[..self.width]
    }
}

pub(super) fn parse<'a>(
    script: &'a str,
    catalog: &Catalog,
    options: ReadOptions<'_>,
) -> Result<Selection<'a>, ReadError> {
    if script.len() > MAX_SCRIPT_BYTES {
        return Err(ReadError::Limit(ReadResource::ScriptBytes));
    }
    options.prepared(script, 0, size_of::<Selection>())?;
    let mut selection = Selection {
        names: [""; MAX_COLUMNS],
        width: 0,
        statements: 0,
    };
    let mut input = Input(script);
    loop {
        options.check()?;
        if selection.statements == MAX_STATEMENTS {
            return Err(ReadError::UnsupportedStatement);
        }
        input.keyword("SELECT")?;
        input.fields(&mut selection, options)?;
        input.keyword("FROM")?;
        if input.word()? != catalog.relation() {
            return Err(ReadError::UnsupportedStatement);
        }
        input.keyword("WHERE")?;
        input.predicate(catalog)?;
        selection.statements += 1;
        let separated = input.consume(';');
        if input.0.is_empty() {
            return Ok(selection);
        }
        if !separated {
            return Err(ReadError::UnsupportedStatement);
        }
    }
}

struct Input<'a>(&'a str);

impl<'a> Input<'a> {
    // A ReadPlan has one projection. Check each subsequent list against the
    // original in place, including its order and exact width.
    fn fields(
        &mut self,
        selection: &mut Selection<'a>,
        options: ReadOptions<'_>,
    ) -> Result<(), ReadError> {
        let mut width = 0;
        loop {
            options.check()?;
            let name = self.word()?;
            let field = selection
                .names
                .get_mut(width)
                .ok_or(ReadError::UnsupportedStatement)?;
            if selection.statements == 0 {
                *field = name;
            } else if *field != name {
                return Err(ReadError::UnsupportedStatement);
            }
            width += 1;
            if !self.consume(',') {
                break;
            }
        }
        if selection.statements != 0 && width != selection.width {
            return Err(ReadError::UnsupportedStatement);
        }
        selection.width = width;
        Ok(())
    }

    fn predicate(&mut self, catalog: &Catalog) -> Result<(), ReadError> {
        let mut depth = 0;
        while self.consume('(') {
            if depth == MAX_DEPTH {
                return Err(ReadError::UnsupportedStatement);
            }
            depth += 1;
        }
        let key = catalog.column(self.word()?)?;
        if key.name != "key"
            || key.component != ComponentId::KEY
            || key.nullable
            || key.logical_type != LogicalType::Binary
            || !self.consume('=')
            || !self.consume('?')
        {
            return Err(ReadError::UnsupportedStatement);
        }
        for _ in 0..depth {
            if !self.consume(')') {
                return Err(ReadError::UnsupportedStatement);
            }
        }
        Ok(())
    }

    fn consume(&mut self, token: char) -> bool {
        self.0 = self.0.trim_ascii_start();
        if let Some(rest) = self.0.strip_prefix(token) {
            self.0 = rest.trim_ascii_start();
            return true;
        }
        false
    }

    fn keyword(&mut self, keyword: &str) -> Result<(), ReadError> {
        if !self.word()?.eq_ignore_ascii_case(keyword) {
            return Err(ReadError::UnsupportedStatement);
        }
        Ok(())
    }

    fn word(&mut self) -> Result<&'a str, ReadError> {
        let remaining = self.0.trim_ascii_start();
        self.0 = remaining.trim_start_matches(|c: char| c.is_ascii_alphanumeric() || c == '_');
        let length = remaining.len() - self.0.len();
        if length == 0 {
            return Err(ReadError::UnsupportedStatement);
        }
        Ok(&remaining[..length])
    }
}
