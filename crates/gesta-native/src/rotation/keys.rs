use gesta_core::{Address, Json};
use gesta_host::{
    HostError, KeyAnswer, RevealError, SealKeys,
    reveal::{self, Answer},
    vault::{KEY_CACHE_CAPACITY, KeyCache},
};

use crate::{Native, now};

impl Native {
    pub(crate) fn seal_keys(&self, subjects: &[String]) -> Result<SealKeys, HostError> {
        self.fetch_named(subjects, false)
    }

    pub(crate) fn rewrite_keys(&self, subjects: &[String]) -> Result<SealKeys, HostError> {
        self.fetch_named(subjects, true)
    }

    fn fetch_named(&self, subjects: &[String], forgotten_ok: bool) -> Result<SealKeys, HostError> {
        let mut keys = SealKeys::default();
        for to in subjects {
            let index = self.rotation.index()?;
            // Aggregate keys may be deleted in an ordinary command. Only cache named keys,
            // whose tombstones are always written through forget_subject on this owner.
            let cacheable = self.limits.key_cache != 0 && to.starts_with("s:");
            let at = now();
            if cacheable
                && let Some(key) = index.cache.borrow_mut().as_mut().and_then(|c| c.get(to, at))
            {
                keys.insert(to, key);
                continue;
            }
            let address = reveal::holder(&self.model, to)
                .ok_or_else(|| HostError::UnknownObject(to.clone()))?;
            let holder = self.model.object_name(&address);
            let wrapped = match self.registered(&holder, |db, object| object.key_get(db, at))? {
                KeyAnswer::Key(wrapped) => wrapped,
                KeyAnswer::Forgotten if forgotten_ok => {
                    keys.forgotten(to);
                    continue;
                }
                KeyAnswer::Forgotten => return Err(HostError::Forgotten { subject: to.clone() }),
                KeyAnswer::Absent => return Err(HostError::Corrupt("holder made no key".into())),
            };
            let key = self.unlocked()?.roots().unwrap(&wrapped, self.model.name(), to)?;
            if cacheable {
                index
                    .cache
                    .borrow_mut()
                    .get_or_insert_with(|| KeyCache::new(self.limits.key_cache, KEY_CACHE_CAPACITY))
                    .put(to, key.clone(), at);
            }
            keys.insert(to, key);
        }
        Ok(keys)
    }

    pub(crate) fn reveal_boxes(&self, sealed: &[Json]) -> Result<Vec<Answer>, HostError> {
        let plan = reveal::plan(&self.model, sealed);
        let mut answers = Vec::with_capacity(plan.holders().len());
        for holder in plan.holders() {
            let name = self.model.object_name(&holder.address);
            let opened = self.read_tx(&name, |db, object| object.reveal(db, &holder.boxes));
            answers.push(opened.map_err(|_| RevealError::Unavailable("holder unavailable".into())));
        }
        Ok(plan.finish(answers))
    }

    pub(crate) fn forget_subject(&self, subject: &str) -> Result<(), HostError> {
        gesta_core::sealed::check_subject(subject)?;
        let index = self.rotation.index()?;
        let name = self.model.object_name(&Address::key(subject));
        // Drop cached plaintext keys before committing, even if the commit answer is lost.
        index.cache.take();
        self.tx(&name, |db, object| object.key_forget(db, now()))
    }
}
