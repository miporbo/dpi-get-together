// Server-side message filter for DPI Get Together.
// Runs inside the Durable Object, so it cannot be bypassed from the browser.
// Returns { ok: true } or { ok: false, reason: 'phone' | 'link' | 'contact' | 'abuse' }.

const BANGLA_DIGITS = "০১২৩৪৫৬৭৮৯";

export function normalizeDigits(text) {
  return String(text).replace(/[০-৯]/g, (ch) => String(BANGLA_DIGITS.indexOf(ch)));
}

// Phone numbers: Bangladeshi mobile in English or Bangla digits,
// with spaces, dashes, dots or brackets between the digits.
function hasPhone(text) {
  const normalized = normalizeDigits(text);
  // Remove separators people use to hide a number: 01712-345 678, 0 1 7 1 2...
  const compact = normalized.replace(/[\s\-().]/g, "");
  if (/(?:\+?880|0)1[3-9]\d{8}/.test(compact)) return true;
  // Any long run of digits is treated as a number being shared.
  if (/\d{9,}/.test(compact)) return true;
  // Spaced-out digits that compaction may have joined with words around them.
  if (/(?:\d[\s\-.]*){9,}\d/.test(normalized)) return true;
  return false;
}

function hasLink(text) {
  const t = text.toLowerCase();
  if (/https?:\/\//.test(t)) return true;
  if (/\bwww\./.test(t)) return true;
  if (/\b[a-z0-9-]+\.(com|net|org|bd|io|me|xyz|info|site|online|live|app|link|page)\b/.test(t)) return true;
  if (/\b[a-z0-9._%+-]+@[a-z0-9.-]+\.[a-z]{2,}\b/.test(t)) return true; // email
  return false;
}

function hasContactHandle(text) {
  const t = text.toLowerCase();
  // @username style handles
  if (/@[a-z0-9_.]{3,}/.test(t)) return true;
  const words = [
    "facebook", "fb id", "fb.com", "messenger", "instagram", "insta id",
    "whatsapp", "whats app", "telegram", "imo number", "snapchat",
    "ফেসবুক", "মেসেঞ্জার", "ইনস্টাগ্রাম", "হোয়াটসঅ্যাপ", "টেলিগ্রাম",
    "নম্বর দাও", "নাম্বার দাও", "number dao", "number daw", "phone number",
  ];
  return words.some((w) => t.includes(w));
}

// Modest abuse list: Bangla, Banglish and English. Kept short on purpose;
// report/block and repeat-strike bans handle the rest.
const ABUSE_WORDS = [
  "খানকি", "মাদারচোদ", "বোনচোদ", "চুদ", "শুয়োরের বাচ্চা", "কুত্তার বাচ্চা",
  "khanki", "madarchod", "bonchod", "chud", "shuyorer baccha", "kuttar baccha",
  "fuck", "fucking", "shit", "bitch", "bastard", "motherfucker",
];

function hasAbuse(text) {
  const t = text.toLowerCase();
  return ABUSE_WORDS.some((w) => t.includes(w));
}

export function checkMessage(rawText) {
  const text = String(rawText ?? "");
  if (hasPhone(text)) return { ok: false, reason: "phone" };
  if (hasLink(text)) return { ok: false, reason: "link" };
  if (hasContactHandle(text)) return { ok: false, reason: "contact" };
  if (hasAbuse(text)) return { ok: false, reason: "abuse" };
  return { ok: true };
}

export const WARNINGS = {
  phone: "ফোন নম্বর পাঠানো যাবে না। নিজের নিরাপত্তার জন্য নম্বর গোপন রাখো।",
  link: "লিংক বা ইমেইল পাঠানো যাবে না। আড্ডা এখানেই রাখো।",
  contact: "ফেসবুক, হোয়াটসঅ্যাপ বা অন্য আইডি দেওয়া যাবে না। পরিচয় গোপন রাখো।",
  abuse: "খারাপ ভাষা ব্যবহার করা যাবে না। সম্মান করে কথা বলো। বারবার করলে আড্ডা বন্ধ হয়ে যাবে।",
};
