//! The form an agent's questions make: their choices, and the "type your own" field beside
//! them. Reading an answer back stays with whoever asked.

use std::collections::HashSet;

use uniji_protocol::elicitation::{
    ElicitationPropertySchema, ElicitationSchema, EnumOption, StringPropertySchema,
    mark_free_text_for, mark_order,
};

/// A choice a question offers.
#[must_use]
pub fn choice(
    value: impl Into<String>,
    title: impl Into<String>,
    description: Option<&str>,
) -> EnumOption {
    EnumOption::new(value.into(), title.into()).description(description.map(str::to_string))
}

/// A form being built, one question at a time.
#[derive(Debug)]
pub struct Form {
    keys: HashSet<String>,
    schema: ElicitationSchema,
}

impl Form {
    /// `keys` are those of every question to be asked, so that no other field takes one.
    pub fn new<K: Into<String>>(keys: impl IntoIterator<Item = K>) -> Self {
        Self {
            keys: keys.into_iter().map(Into::into).collect(),
            schema: ElicitationSchema::new(),
        }
    }

    /// Asks the next question under `key`.
    pub fn ask(
        &mut self,
        key: &str,
        property: impl Into<ElicitationPropertySchema>,
        required: bool,
    ) {
        let schema = std::mem::take(&mut self.schema);
        self.schema = schema.property(key, property, required);
    }

    /// Puts `other` after the question under `key` as its "type your own" field, and returns
    /// the field's own key.
    pub fn offer_free_text(&mut self, key: &str, mut other: StringPropertySchema) -> String {
        mark_free_text_for(&mut other, key);
        let mut companion = format!("{key}_other");
        while self.keys.contains(&companion) {
            companion.push('_');
        }
        self.ask(&companion, other, false);
        companion
    }

    /// The form, its order marked.
    #[must_use]
    pub fn finish(mut self) -> ElicitationSchema {
        mark_order(&mut self.schema, []);
        self.schema
    }
}

#[cfg(test)]
mod tests {
    use uniji_protocol::elicitation::free_text_for;

    use super::*;

    #[test]
    fn a_free_text_key_is_never_a_questions_key() {
        let keys = ["a", "a_other", "a_other_"];
        let mut form = Form::new(keys);
        for key in keys {
            form.ask(key, StringPropertySchema::new(), false);
        }

        let companion = form.offer_free_text("a", StringPropertySchema::new());
        let schema = form.finish();

        assert_eq!(companion, "a_other__");
        assert_eq!(free_text_for(&schema.properties[&companion]), Some("a"));
        assert_eq!(schema.properties.len(), 4);
    }
}
