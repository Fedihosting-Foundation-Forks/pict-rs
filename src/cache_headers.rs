use actix_web::{
    http::{
        header::{
            EntityTag, HttpDate, IfMatch, IfModifiedSince, IfNoneMatch, IfRange, IfUnmodifiedSince,
            Range, IF_MATCH, IF_NONE_MATCH,
        },
        Method,
    },
    web::Header,
    FromRequest, HttpResponse,
};
use std::time::SystemTime;

use crate::{details::Details, future::LocalBoxFuture, repo::Hash};

#[derive(Debug)]
pub(crate) struct CacheHeaders {
    method: Method,
    if_match: Option<IfMatch>,
    if_unmodified_since: Option<IfUnmodifiedSince>,
    if_none_match: Option<IfNoneMatch>,
    if_modified_since: Option<IfModifiedSince>,
    if_range: Option<IfRange>,
    range: Option<Range>,
}

impl FromRequest for CacheHeaders {
    type Error = std::convert::Infallible;
    type Future = LocalBoxFuture<'static, Result<Self, Self::Error>>;

    fn from_request(
        req: &actix_web::HttpRequest,
        _payload: &mut actix_web::dev::Payload,
    ) -> Self::Future {
        let method = Method::extract(req);
        let if_match = Option::<Header<IfMatch>>::extract(req);
        let if_unmodified_since = Option::<Header<IfUnmodifiedSince>>::extract(req);
        let if_none_match = Option::<Header<IfNoneMatch>>::extract(req);
        let if_modified_since = Option::<Header<IfModifiedSince>>::extract(req);
        let if_range = Option::<Header<IfRange>>::extract(req);
        let range = Option::<Header<Range>>::extract(req);

        // workaround for missing If-Match and If-None-Match parsing as present with no etags
        let if_match_present = req.headers().contains_key(IF_MATCH);
        let if_none_match_present = req.headers().contains_key(IF_NONE_MATCH);

        Box::pin(async move {
            let (
                method,
                if_match,
                if_unmodified_since,
                if_none_match,
                if_modified_since,
                if_range,
                range,
            ) = tokio::join!(
                method,
                if_match,
                if_unmodified_since,
                if_none_match,
                if_modified_since,
                if_range,
                range
            );

            Ok(CacheHeaders {
                method: method?,
                if_match: if if_match_present {
                    if_match?.map(|Header(h)| h)
                } else {
                    None
                },
                if_unmodified_since: if_unmodified_since?.map(|Header(h)| h),
                if_none_match: if if_none_match_present {
                    if_none_match?.map(|Header(h)| h)
                } else {
                    None
                },
                if_modified_since: if_modified_since?.map(|Header(h)| h),
                if_range: if_range?.map(|Header(h)| h),
                range: range?.map(|Header(h)| h),
            })
        })
    }
}

fn method_response(method: Method) -> HttpResponse {
    if method == Method::GET || method == Method::HEAD {
        HttpResponse::NotModified().finish()
    } else {
        HttpResponse::PreconditionFailed().finish()
    }
}

fn httpdate(details: &Details) -> HttpDate {
    let time: SystemTime = details.created_at().into();

    time.into()
}

impl CacheHeaders {
    // from RFC 9110
    //
    // https://httpwg.org/specs/rfc9110.html#rfc.section.13.2.2
    #[tracing::instrument(skip(details))]
    pub(crate) fn process_matches(
        self,
        hash: &Hash,
        details: &Details,
    ) -> Result<(EntityTag, Option<Range>), HttpResponse> {
        let hash_string = hash.to_base64();
        let strong_hash = EntityTag::new_strong(hash_string);

        if let Some(if_match) = &self.if_match {
            // step 1
            match if_match {
                IfMatch::Any => {}
                IfMatch::Items(entity_tags) => {
                    if !entity_tags.iter().any(|e| e.strong_eq(&strong_hash)) {
                        return Err(HttpResponse::PreconditionFailed().finish());
                    }
                }
            }
        } else if let Some(if_unmodified_since) = &self.if_unmodified_since {
            // step 2
            if if_unmodified_since.0 < httpdate(details) {
                return Err(HttpResponse::PreconditionFailed().finish());
            }
        }

        if let Some(if_none_match) = &self.if_none_match {
            // step 3
            match if_none_match {
                IfNoneMatch::Any => return Err(method_response(self.method)),
                IfNoneMatch::Items(entity_tags) => {
                    if entity_tags.iter().any(|etag| etag.weak_eq(&strong_hash)) {
                        return Err(method_response(self.method));
                    }
                }
            }
        } else if let Some(if_modified_since) = &self.if_modified_since {
            // step 4
            if if_modified_since.0 >= httpdate(details) {
                return Err(HttpResponse::NotModified().finish());
            }
        }

        // step 5
        if self.method == Method::GET || self.method == Method::HEAD {
            if let Some(if_range) = &self.if_range {
                match if_range {
                    IfRange::Date(if_range_httpdate) => {
                        if *if_range_httpdate == httpdate(details) {
                            Ok((strong_hash, self.range))
                        } else {
                            Ok((strong_hash, None))
                        }
                    }
                    IfRange::EntityTag(etag) => {
                        if etag.strong_eq(&strong_hash) {
                            Ok((strong_hash, self.range))
                        } else {
                            Ok((strong_hash, None))
                        }
                    }
                }
            } else {
                Ok((strong_hash, self.range))
            }
        } else {
            Ok((strong_hash, self.range))
        }
    }
}
