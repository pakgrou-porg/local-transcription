import logging


logger = logging.getLogger(__name__)


def render_summary_to_html(summary_dict):
    """
    Render a summary dictionary to an HTML email body.
    
    STRUCTURE: full <html><head><body> document
    CSS: inline only, Gmail-safe, no external stylesheets
    FONT: Arial, sans-serif
    BACKGROUND: #f9f9f9
    WIDTH: max-width 700px
    
    SECTIONS (in order):
      <h2> meeting_subject
      <h3> Participants   → per person: name, share of words spoken, and a
                            nested <ul> of their contributions (replaces
                            Speakers when present)
      <h3> Speakers       → <ul><li> per speaker (when no participants)
      <h3> Action Items   → <ul><li><strong>assigned_to</strong>: action</li>
      <h3> Discussion Topics → <ul><li> per topic
      <h3> Resourcing     → <ul><li> per item
    
    Args:
        summary_dict (dict): Summary with keys: meeting_subject, speakers,
                            participants, action_items, discussion_topics,
                            resourcing
        
    Returns:
        str: Full HTML document as string
    """
    # Extract data with defaults
    meeting_subject = summary_dict.get("meeting_subject", "Meeting Summary")
    speakers = summary_dict.get("speakers", [])
    participants = [
        p for p in (summary_dict.get("participants") or [])
        if isinstance(p, dict) and p.get("speaker")
    ]
    action_items = summary_dict.get("action_items", [])
    discussion_topics = summary_dict.get("discussion_topics", [])
    resourcing = summary_dict.get("resourcing", [])
    
    # Escape HTML special characters
    def escape_html(text):
        if not isinstance(text, str):
            text = str(text)
        return (text
                .replace("&", "&amp;")
                .replace("<", "&lt;")
                .replace(">", "&gt;")
                .replace('"', "&quot;")
                .replace("'", "&#39;"))
    
    title_keys = ("topic", "title", "name", "subject", "heading")
    detail_keys = ("details", "detail", "description", "summary", "notes", "discussion")

    def first_value(entry, keys):
        for key in keys:
            value = entry.get(key)
            if value:
                return key, value
        return None, None

    def plain(value):
        """Flatten a value to text without showing dict/list syntax."""
        if isinstance(value, dict):
            return "; ".join(plain(v) for v in value.values() if v)
        if isinstance(value, (list, tuple)):
            return "; ".join(plain(v) for v in value if v)
        return str(value)

    def format_entry(item):
        """
        Render a list entry as HTML.

        Plain strings are escaped as-is. Objects such as
        {"topic": ..., "details": ...} render the title in bold followed by the
        details, without the key names.
        """
        if not isinstance(item, dict):
            return escape_html(plain(item))

        title_key, title = first_value(item, title_keys)
        detail_key, details = first_value(item, detail_keys)
        if title is None:
            return escape_html(plain(item))

        rest = [v for k, v in item.items() if k not in (title_key, detail_key) and v]
        body = "; ".join(plain(v) for v in ([details] if details else []) + rest)
        html = f"<strong>{escape_html(plain(title))}</strong>"
        if body:
            html += f"<br>{escape_html(body)}"
        return html

    # Build HTML
    html_parts = [
        "<!DOCTYPE html>",
        "<html>",
        "<head>",
        '<meta charset="UTF-8">',
        '<meta name="viewport" content="width=device-width, initial-scale=1.0">',
        "<style>",
        "body { font-family: Arial, sans-serif; background-color: #f9f9f9; }",
        ".container { max-width: 700px; margin: 0 auto; padding: 20px; background-color: #ffffff; border-radius: 5px; }",
        "h2 { color: #333333; border-bottom: 2px solid #007bff; padding-bottom: 10px; }",
        "h3 { color: #555555; margin-top: 20px; }",
        "ul { list-style-type: disc; margin: 10px 0; padding-left: 20px; }",
        "li { margin: 8px 0; line-height: 1.6; }",
        "strong { color: #333333; }",
        ".share { color: #777777; font-size: 0.9em; }",
        "</style>",
        "</head>",
        "<body>",
        '<div class="container">',
    ]
    
    # Meeting subject
    html_parts.append(f"<h2>{escape_html(meeting_subject)}</h2>")
    
    def format_share(value):
        if not isinstance(value, (int, float)) or isinstance(value, bool):
            return ""
        text = "&lt;1%" if 0 < value < 1 else f"{value:.0f}%"
        return f' <span class="share">({text} of words spoken)</span>'

    # Participants (per-speaker section)
    if participants:
        html_parts.append("<h3>Participants</h3>")
        html_parts.append("<ul>")
        for person in participants:
            entry = f"<strong>{escape_html(plain(person['speaker']))}</strong>"
            entry += format_share(person.get("word_share_pct"))
            contributions = person.get("contributions") or []
            if isinstance(contributions, str):
                contributions = [contributions]
            if contributions:
                entry += "<ul>" + "".join(
                    f"<li>{escape_html(plain(c))}</li>" for c in contributions if c
                ) + "</ul>"
            html_parts.append(f"<li>{entry}</li>")
        html_parts.append("</ul>")

    # Speakers
    if speakers and not participants:
        html_parts.append("<h3>Speakers</h3>")
        html_parts.append("<ul>")
        for speaker in speakers:
            html_parts.append(f"<li>{format_entry(speaker)}</li>")
        html_parts.append("</ul>")
    
    # Action Items
    if action_items:
        html_parts.append("<h3>Action Items</h3>")
        html_parts.append("<ul>")
        for item in action_items:
            if not isinstance(item, dict):
                html_parts.append(f"<li>{escape_html(plain(item))}</li>")
                continue
            assigned_to = escape_html(plain(item.get("assigned_to", "Unassigned")))
            action = escape_html(plain(item.get("action", "")))
            html_parts.append(f"<li><strong>{assigned_to}</strong>: {action}</li>")
        html_parts.append("</ul>")
    
    # Discussion Topics
    if discussion_topics:
        html_parts.append("<h3>Discussion Topics</h3>")
        html_parts.append("<ul>")
        for topic in discussion_topics:
            html_parts.append(f"<li>{format_entry(topic)}</li>")
        html_parts.append("</ul>")
    
    # Resourcing
    if resourcing:
        html_parts.append("<h3>Resourcing</h3>")
        html_parts.append("<ul>")
        for item in resourcing:
            html_parts.append(f"<li>{format_entry(item)}</li>")
        html_parts.append("</ul>")
    
    # Close HTML
    html_parts.extend([
        "</div>",
        "</body>",
        "</html>",
    ])
    
    html = "\n".join(html_parts)
    logger.info(f"Rendered HTML for meeting: {meeting_subject}")
    return html
