use std::{io, str, sync::LazyLock};

use http::Uri;
use httparse::{EMPTY_HEADER, Header};
use ocip_client::{
    ContentEncoding, ContentProfile, MAX_BINARY_CHUNK_BYTES, MAX_BINARY_STREAM_BYTES,
    MAX_BUFFERED_BODY_BYTES,
};
use tokio::{
    io::{AsyncBufReadExt, AsyncReadExt, AsyncWrite, AsyncWriteExt, BufReader},
    net::TcpStream,
};

const MAX_HEAD_BYTES: usize = 16 * 1024;
const MAX_FIELDS: usize = 64;
const MAX_CHUNK_LINE: usize = 128;
const PREVIEW_BYTES: usize = 1024;
static ISTAG: LazyLock<String> = LazyLock::new(|| uuid::Uuid::new_v4().simple().to_string());

#[derive(Clone, Copy, Debug)]
pub enum Status {
    Continue,
    Ok,
    NoContent,
    BadRequest,
    NotFound,
    MethodNotAllowed,
    TooLarge,
    UnsupportedType,
    NotImplemented,
    BadGateway,
    VersionNotSupported,
}

impl Status {
    fn line(self) -> &'static str {
        match self {
            Self::Continue => "100 Continue",
            Self::Ok => "200 OK",
            Self::NoContent => "204 No Content",
            Self::BadRequest => "400 Bad Request",
            Self::NotFound => "404 ICAP Service Not Found",
            Self::MethodNotAllowed => "405 Method Not Allowed",
            Self::TooLarge => "413 Content Too Large",
            Self::UnsupportedType => "415 Unsupported Media Type",
            Self::NotImplemented => "501 Not Implemented",
            Self::BadGateway => "502 Bad Gateway",
            Self::VersionNotSupported => "505 ICAP Version Not Supported",
        }
    }
}

pub enum Failure {
    Reject(Status),
    Disconnected,
}

impl From<Status> for Failure {
    fn from(status: Status) -> Self {
        Self::Reject(status)
    }
}

impl From<io::Error> for Failure {
    fn from(error: io::Error) -> Self {
        if error.kind() == io::ErrorKind::UnexpectedEof {
            Self::Reject(Status::BadRequest)
        } else {
            Self::Disconnected
        }
    }
}

#[derive(Clone, Copy, PartialEq, Eq)]
pub enum Service {
    Request,
    Response,
}

impl Service {
    fn method(self) -> &'static str {
        match self {
            Self::Request => "REQMOD",
            Self::Response => "RESPMOD",
        }
    }

    fn header_section(self) -> &'static str {
        match self {
            Self::Request => "req-hdr",
            Self::Response => "res-hdr",
        }
    }

    fn body_section(self) -> &'static str {
        match self {
            Self::Request => "req-body",
            Self::Response => "res-body",
        }
    }
}

pub struct Request {
    pub service: Service,
    pub options: bool,
    pub close: bool,
    pub allow_204: bool,
    pub has_body: bool,
    preview: Option<usize>,
    context_size: usize,
    head_size: usize,
}

impl Request {
    pub async fn read(io: &mut BufReader<TcpStream>) -> Result<Option<Self>, Failure> {
        let mut head = Vec::new();
        if !read_line(io, &mut head, MAX_HEAD_BYTES).await? {
            return Ok(None);
        }
        let line_size = head.len();
        loop {
            let previous = head.len();
            if !read_line(io, &mut head, MAX_HEAD_BYTES - previous).await? {
                return Err(Status::BadRequest.into());
            }
            if head.len() == previous + 2 {
                break;
            }
        }

        let line = str::from_utf8(&head[..line_size - 2]).map_err(|_| Status::BadRequest)?;
        let mut parts = line.split(' ');
        let (Some(method), Some(uri), Some(version), None) =
            (parts.next(), parts.next(), parts.next(), parts.next())
        else {
            return Err(Status::BadRequest.into());
        };
        if version != "ICAP/1.0" {
            return Err(Status::VersionNotSupported.into());
        }
        let uri = uri.parse::<Uri>().map_err(|_| Status::BadRequest)?;
        if uri.scheme_str() != Some("icap") || uri.host().is_none() {
            return Err(Status::BadRequest.into());
        }
        let service = match uri.path_and_query().map(http::uri::PathAndQuery::as_str) {
            Some("/reqmod") => Service::Request,
            Some("/respmod") => Service::Response,
            _ => return Err(Status::NotFound.into()),
        };
        let options = match method {
            "OPTIONS" => true,
            "REQMOD" | "RESPMOD" if method == service.method() => false,
            "REQMOD" | "RESPMOD" => return Err(Status::MethodNotAllowed.into()),
            _ => return Err(Status::NotImplemented.into()),
        };

        let mut fields = [EMPTY_HEADER; MAX_FIELDS];
        let httparse::Status::Complete((length, headers)) =
            httparse::parse_headers(&head[line_size..], &mut fields)
                .map_err(|_| Status::BadRequest)?
        else {
            return Err(Status::BadRequest.into());
        };
        if length != head.len() - line_size
            || single_header(headers, "host")?.is_none_or(str::is_empty)
            || single_header(headers, "transfer-encoding")?.is_some()
            || single_header(headers, "content-length")?.is_some()
        {
            return Err(Status::BadRequest.into());
        }
        let encapsulated = single_header(headers, "encapsulated")?;
        let preview = single_header(headers, "preview")?
            .map(|value| decimal(value, PREVIEW_BYTES))
            .transpose()?;
        let (context_size, head_size, has_body) = if options {
            if preview.is_some() || !matches!(encapsulated, None | Some("null-body=0")) {
                return Err(Status::BadRequest.into());
            }
            (0, 0, false)
        } else {
            sections(encapsulated.ok_or(Status::BadRequest)?, service)?
        };

        Ok(Some(Self {
            service,
            options,
            close: has_token(headers, "connection", "close")?,
            allow_204: has_token(headers, "allow", "204")?,
            has_body,
            preview,
            context_size,
            head_size,
        }))
    }
}

fn sections(value: &str, service: Service) -> Result<(usize, usize, bool), Status> {
    let mut sections = value.split(',').map(|part| {
        let (name, offset) = part.trim().split_once('=').ok_or(Status::BadRequest)?;
        Ok((name, decimal(offset, MAX_HEAD_BYTES)?))
    });
    let first = sections.next().ok_or(Status::BadRequest)??;
    let second = sections.next().ok_or(Status::BadRequest)??;
    let (context_size, (body, head_size)) = match (service, first, second) {
        (Service::Response, ("req-hdr", 0), ("res-hdr", start)) if start > 0 => {
            (start, sections.next().ok_or(Status::BadRequest)??)
        }
        (_, (name, 0), end) if name == service.header_section() => (0, end),
        _ => return Err(Status::BadRequest),
    };
    if sections.next().is_some()
        || head_size <= context_size
        || (body != "null-body" && body != service.body_section())
    {
        return Err(Status::BadRequest);
    }
    Ok((context_size, head_size, body != "null-body"))
}

fn decimal(value: &str, limit: usize) -> Result<usize, Status> {
    if value.is_empty() || !value.bytes().all(|byte| byte.is_ascii_digit()) {
        return Err(Status::BadRequest);
    }
    value
        .parse()
        .ok()
        .filter(|number| *number <= limit)
        .ok_or(Status::TooLarge)
}

async fn read_line(
    io: &mut BufReader<TcpStream>,
    bytes: &mut Vec<u8>,
    limit: usize,
) -> Result<bool, Failure> {
    let start = bytes.len();
    let length = (&mut *io)
        .take(limit as u64)
        .read_until(b'\n', bytes)
        .await?;
    let line = &bytes[start..];
    if line.ends_with(b"\r\n") && !line[..length - 2].contains(&b'\r') {
        return Ok(true);
    }
    if length == limit {
        return Err(Status::TooLarge.into());
    }
    if length == 0 {
        return Ok(false);
    }
    Err(Status::BadRequest.into())
}

fn single_header<'a>(headers: &[Header<'a>], name: &str) -> Result<Option<&'a str>, Status> {
    let mut entries = headers
        .iter()
        .filter(|header| header.name.eq_ignore_ascii_case(name));
    let value = entries.next().map(|header| str::from_utf8(header.value));
    if entries.next().is_some() {
        return Err(Status::BadRequest);
    }
    value.transpose().map_err(|_| Status::BadRequest)
}

fn has_token(headers: &[Header<'_>], name: &str, token: &str) -> Result<bool, Status> {
    Ok(single_header(headers, name)?.is_some_and(|value| {
        value
            .split(',')
            .any(|part| part.trim().eq_ignore_ascii_case(token))
    }))
}

pub async fn read_encapsulated(
    io: &mut BufReader<TcpStream>,
    request: &Request,
) -> Result<Vec<u8>, Failure> {
    let mut bytes = vec![0; request.head_size];
    io.read_exact(&mut bytes).await?;
    Ok(bytes)
}

pub struct HttpMessage<'a> {
    pub raw: &'a [u8],
    pub content_type: &'a str,
    pub encoding: ContentEncoding,
    profile: ContentProfile,
    fields: Vec<Header<'a>>,
    length: Option<usize>,
    body_forbidden: bool,
    partial: bool,
}

impl<'a> HttpMessage<'a> {
    pub fn parse(bytes: &'a [u8], request: &Request) -> Result<Self, Status> {
        let (context, raw) = bytes.split_at(request.context_size);
        let mut fields = [EMPTY_HEADER; MAX_FIELDS];
        let head_request = if context.is_empty() {
            false
        } else {
            let mut headers = [EMPTY_HEADER; MAX_FIELDS];
            parse_http_request(context, &mut headers)? == "HEAD"
        };
        let status = match request.service {
            Service::Request => {
                parse_http_request(raw, &mut fields)?;
                None
            }
            Service::Response => {
                let mut response = httparse::Response::new(&mut fields);
                check_http_head(raw, response.parse(raw))?;
                response
                    .code
                    .filter(|code| (200..600).contains(code))
                    .ok_or(Status::BadRequest)
                    .map(Some)?
            }
        };
        let fields: Vec<_> = fields
            .into_iter()
            .take_while(|field| !field.name.is_empty())
            .collect();
        if fields.iter().any(|header| {
            [
                "connection",
                "keep-alive",
                "proxy-authenticate",
                "proxy-authorization",
                "proxy-connection",
                "te",
                "trailer",
                "transfer-encoding",
                "upgrade",
            ]
            .iter()
            .any(|name| header.name.eq_ignore_ascii_case(name))
        }) {
            return Err(Status::BadRequest);
        }
        let body_forbidden = head_request || matches!(status, Some(204 | 205 | 304));
        let length = single_header(&fields, "content-length")?
            .map(|value| decimal(value, usize::MAX))
            .transpose()?;
        if body_forbidden && request.has_body {
            return Err(Status::BadRequest);
        }
        if !head_request
            && status != Some(304)
            && length.is_some_and(|length| !request.has_body && length != 0)
        {
            return Err(Status::BadRequest);
        }
        let content_type = single_header(&fields, "content-type")?
            .or_else(|| (!request.has_body).then_some("text/plain"))
            .ok_or(Status::UnsupportedType)?;
        let profile =
            ContentProfile::from_media_type(content_type).ok_or(Status::UnsupportedType)?;
        let encoding = ContentEncoding::from_header(single_header(&fields, "content-encoding")?)
            .ok_or(Status::UnsupportedType)?;
        let limit = if profile.supports_binary_streaming() {
            MAX_BINARY_STREAM_BYTES
        } else {
            MAX_BUFFERED_BODY_BYTES
        };
        if !head_request && status != Some(304) && length.is_some_and(|length| length > limit) {
            return Err(Status::TooLarge);
        }
        let partial = status == Some(206) || single_header(&fields, "content-range")?.is_some();
        Ok(Self {
            raw,
            content_type,
            encoding,
            profile,
            fields,
            length,
            body_forbidden,
            partial,
        })
    }

    pub fn streams_binary(&self, request: &Request) -> bool {
        request.has_body
            && self.profile.supports_binary_streaming()
            && (self.encoding != ContentEncoding::Identity
                || self
                    .length
                    .is_none_or(|length| length > MAX_BUFFERED_BODY_BYTES))
    }

    pub fn is_identity_file(&self) -> bool {
        self.profile == ContentProfile::File && self.encoding == ContentEncoding::Identity
    }

    pub fn replacement_head(&self, service: Service, length: usize) -> Result<Vec<u8>, Status> {
        if self.body_forbidden || self.partial {
            return Err(Status::BadGateway);
        }
        let end = self
            .raw
            .iter()
            .position(|&byte| byte == b'\n')
            .ok_or(Status::BadRequest)?;
        let mut head = self.raw[..=end].to_vec();
        for field in &self.fields {
            let stale = [
                "content-length",
                "content-md5",
                "digest",
                "content-digest",
                "repr-digest",
            ];
            if stale
                .iter()
                .any(|name| field.name.eq_ignore_ascii_case(name))
                || (service == Service::Response && field.name.eq_ignore_ascii_case("etag"))
            {
                continue;
            }
            head.extend_from_slice(field.name.as_bytes());
            head.extend_from_slice(b": ");
            head.extend_from_slice(field.value);
            head.extend_from_slice(b"\r\n");
        }
        head.extend_from_slice(format!("Content-Length: {length}\r\n\r\n").as_bytes());
        Ok(head)
    }
}

fn check_http_head(raw: &[u8], result: httparse::Result<usize>) -> Result<(), Status> {
    if result != Ok(httparse::Status::Complete(raw.len()))
        || raw.starts_with(b"\r\n")
        || !raw.ends_with(b"\r\n\r\n")
        || raw.iter().enumerate().any(|(index, &byte)| {
            (byte == b'\n' && (index == 0 || raw[index - 1] != b'\r'))
                || (byte == b'\r' && raw.get(index + 1) != Some(&b'\n'))
        })
    {
        return Err(Status::BadRequest);
    }
    Ok(())
}

fn parse_http_request<'a>(raw: &'a [u8], fields: &mut [Header<'a>]) -> Result<&'a str, Status> {
    let mut request = httparse::Request::new(fields);
    check_http_head(raw, request.parse(raw))?;
    match request.method {
        Some("CONNECT") | None => Err(Status::BadRequest),
        Some(method) => Ok(method),
    }
}

pub async fn read_body(
    io: &mut BufReader<TcpStream>,
    request: &Request,
    message: &HttpMessage<'_>,
) -> Result<(Vec<u8>, bool), Failure> {
    let mut body = Vec::new();
    let preview_completed = transfer_body(
        io,
        request,
        message,
        &mut body,
        None,
        MAX_BUFFERED_BODY_BYTES,
    )
    .await?;
    if message.encoding == ContentEncoding::Identity
        && message.profile == ContentProfile::PlainText
        && !message.profile.validates(&body)
    {
        return Err(Status::UnsupportedType.into());
    }
    Ok((body, preview_completed))
}

pub async fn transfer_body(
    io: &mut BufReader<TcpStream>,
    request: &Request,
    message: &HttpMessage<'_>,
    mut output: impl AsyncWrite + Unpin,
    mut retained: Option<&mut (dyn AsyncWrite + Unpin + Send)>,
    limit: usize,
) -> Result<bool, Failure> {
    if !request.has_body {
        return Ok(request.preview.is_some());
    }
    let mut length = 0;
    let preview_completed = if let Some(preview) = request.preview {
        let complete =
            read_chunks(io, &mut output, &mut retained, &mut length, preview, true).await?;
        if !complete {
            if message.length.is_some_and(|declared| declared < length) {
                return Err(Status::BadRequest.into());
            }
            reply(
                io.get_mut(),
                Status::Continue,
                false,
                "null-body=0",
                "",
                b"",
                None,
            )
            .await?;
            read_chunks(io, &mut output, &mut retained, &mut length, limit, false).await?;
        }
        complete
    } else {
        read_chunks(io, &mut output, &mut retained, &mut length, limit, false).await?;
        false
    };
    if message.length.is_some_and(|declared| declared != length) {
        return Err(Status::BadRequest.into());
    }
    Ok(preview_completed)
}

async fn read_chunks(
    io: &mut BufReader<TcpStream>,
    output: &mut (impl AsyncWrite + Unpin),
    retained: &mut Option<&mut (dyn AsyncWrite + Unpin + Send)>,
    length: &mut usize,
    limit: usize,
    preview: bool,
) -> Result<bool, Failure> {
    let mut line = Vec::new();
    let mut buffer = vec![0_u8; MAX_BINARY_CHUNK_BYTES];
    loop {
        line.clear();
        if !read_line(io, &mut line, MAX_CHUNK_LINE).await? {
            return Err(Status::BadRequest.into());
        }
        let line = str::from_utf8(&line[..line.len() - 2]).map_err(|_| Status::BadRequest)?;
        let (size, extension) = match line.split_once(';') {
            Some((size, extension)) => (size.trim_end_matches([' ', '\t']), Some(extension.trim())),
            None => (line, None),
        };
        if size.is_empty() || !size.bytes().all(|byte| byte.is_ascii_hexdigit()) {
            return Err(Status::BadRequest.into());
        }
        let size = usize::from_str_radix(size, 16).map_err(|_| Status::TooLarge)?;
        let ieof = extension == Some("ieof");
        if extension.is_some() && !(preview && size == 0 && ieof) {
            return Err(Status::BadRequest.into());
        }
        if size > limit - *length {
            return Err(Status::TooLarge.into());
        }
        *length += size;
        let mut remaining = size;
        while remaining > 0 {
            let capacity = remaining.min(buffer.len());
            let count = io.read(&mut buffer[..capacity]).await?;
            if count == 0 {
                return Err(Status::BadRequest.into());
            }
            let data = &buffer[..count];
            if let Some(retained) = retained.as_deref_mut() {
                tokio::try_join!(output.write_all(data), retained.write_all(data))?;
            } else {
                output.write_all(data).await?;
            }
            remaining -= count;
        }
        let mut delimiter = [0; 2];
        io.read_exact(&mut delimiter).await?;
        if delimiter != *b"\r\n" {
            return Err(Status::BadRequest.into());
        }
        if size == 0 {
            return Ok(ieof);
        }
    }
}

pub async fn options(
    io: &mut TcpStream,
    service: Service,
    close: bool,
    connections: usize,
) -> io::Result<()> {
    let headers = format!(
        "Methods: {}\r\nService: OCIP\r\nAllow: 204\r\nPreview: {PREVIEW_BYTES}\r\nTransfer-Preview: *\r\nMax-Connections: {connections}\r\nOptions-TTL: 60\r\n",
        service.method()
    );
    reply(io, Status::Ok, close, "null-body=0", &headers, b"", None).await
}

pub async fn http_reply(
    io: &mut TcpStream,
    close: bool,
    service: Service,
    head: &[u8],
    body: Option<&[u8]>,
) -> io::Result<()> {
    let body_section = if body.is_some() {
        service.body_section()
    } else {
        "null-body"
    };
    let sections = format!(
        "{}=0, {body_section}={}",
        service.header_section(),
        head.len()
    );
    reply(io, Status::Ok, close, &sections, "", head, body).await
}

pub async fn replay(
    socket: &mut TcpStream,
    close: bool,
    service: Service,
    head: &[u8],
    file: tokio::fs::File,
) -> io::Result<()> {
    let length = file.metadata().await?.len();
    let sections = format!(
        "{}=0, {}={}",
        service.header_section(),
        service.body_section(),
        head.len()
    );
    if length == 0 {
        return reply(socket, Status::Ok, close, &sections, "", head, Some(b"")).await;
    }
    reply_head(socket, Status::Ok, close, &sections, "", head, Some(length)).await?;
    replay_bytes(socket, file, length).await?;
    socket.write_all(b"\r\n0\r\n\r\n").await
}

#[cfg(target_os = "linux")]
async fn replay_bytes(
    socket: &mut TcpStream,
    file: tokio::fs::File,
    length: u64,
) -> io::Result<()> {
    use tokio::io::{AsyncSeekExt, Interest};

    let file = file.into_std().await;
    let mut offset = 0;
    while offset < length {
        let count = (length - offset) as usize;
        let written = socket
            .async_io(Interest::WRITABLE, || {
                rustix::fs::sendfile(&*socket, &file, Some(&mut offset), count)
                    .map_err(io::Error::from)
            })
            .await;
        match written {
            Ok(0) => return Err(io::ErrorKind::UnexpectedEof.into()),
            Ok(_) => {}
            Err(error) if error.kind() == io::ErrorKind::Interrupted => {}
            Err(error)
                if matches!(
                    error.kind(),
                    io::ErrorKind::Unsupported | io::ErrorKind::InvalidInput
                ) =>
            {
                let mut file = tokio::fs::File::from_std(file);
                file.seek(io::SeekFrom::Start(offset)).await?;
                return copy_exactly(socket, file, length - offset).await;
            }
            Err(error) => return Err(error),
        }
    }
    Ok(())
}

#[cfg(not(target_os = "linux"))]
async fn replay_bytes(
    socket: &mut TcpStream,
    file: tokio::fs::File,
    length: u64,
) -> io::Result<()> {
    copy_exactly(socket, file, length).await
}

async fn copy_exactly(
    socket: &mut TcpStream,
    file: tokio::fs::File,
    length: u64,
) -> io::Result<()> {
    if tokio::io::copy(&mut file.take(length), socket).await? != length {
        return Err(io::ErrorKind::UnexpectedEof.into());
    }
    Ok(())
}

pub async fn reply(
    io: &mut TcpStream,
    status: Status,
    close: bool,
    sections: &str,
    headers: &str,
    http_head: &[u8],
    body: Option<&[u8]>,
) -> io::Result<()> {
    let length = body
        .filter(|body| !body.is_empty())
        .map(|body| body.len() as u64);
    reply_head(io, status, close, sections, headers, http_head, length).await?;
    if let Some(body) = body {
        if body.is_empty() {
            io.write_all(b"0\r\n\r\n").await?;
        } else {
            io.write_all(body).await?;
            io.write_all(b"\r\n0\r\n\r\n").await?;
        }
    }
    Ok(())
}

async fn reply_head(
    socket: &mut TcpStream,
    status: Status,
    close: bool,
    sections: &str,
    headers: &str,
    http_head: &[u8],
    length: Option<u64>,
) -> io::Result<()> {
    use std::io::Write;

    let connection = if close { "Connection: close\r\n" } else { "" };
    let head = format!(
        "ICAP/1.0 {}\r\nISTag: \"{}\"\r\n{connection}{headers}Encapsulated: {sections}\r\n\r\n",
        status.line(),
        *ISTAG
    );
    let mut prefix = head.into_bytes();
    prefix.extend_from_slice(http_head);
    if let Some(length) = length {
        write!(&mut prefix, "{length:x}\r\n")?;
    }
    socket.write_all(&prefix).await
}
