use mygo_model::pricing::{self, CompiledBook};
use std::{cell::RefCell, collections::VecDeque, rc::Rc};

pub(crate) fn compiled_book(
    row: &rusqlite::Row<'_>,
    col: usize,
) -> rusqlite::Result<Option<Rc<CompiledBook>>> {
    use rusqlite::types::ValueRef;
    type BookCache = VecDeque<(Box<[u8]>, Rc<CompiledBook>)>;
    thread_local! {
        static BOOKS: RefCell<BookCache> = const { RefCell::new(VecDeque::new()) };
    }
    let raw = match row.get_ref(col)? {
        ValueRef::Null => return Ok(None),
        ValueRef::Text(bytes) | ValueRef::Blob(bytes) => bytes,
        _ => &[][..],
    };
    let cacheable = !raw.is_empty() && raw.len() <= 128 * 1024;
    if cacheable
        && let Some(book) = BOOKS.with_borrow(|cache| {
            cache
                .iter()
                .find(|(key, _)| key.as_ref() == raw)
                .map(|(_, book)| Rc::clone(book))
        })
    {
        return Ok(Some(book));
    }
    let Ok(book) = pricing::compile(&row.get(col)?) else {
        return Ok(None);
    };
    let compiled = Rc::new(book);
    if cacheable {
        BOOKS.with_borrow_mut(|cache| {
            if cache.len() == 8 {
                cache.pop_front();
            }
            cache.push_back((raw.into(), Rc::clone(&compiled)));
        });
    }
    Ok(Some(compiled))
}
