// Copyright (c) 2026 The liustack/sqlite Authors.
// SPDX-License-Identifier: MIT
// Use of this source code is governed by the MIT license in LICENSE at the
// root of this repository.

package multilingual

// samples are texts for TestFrozen and the benchmark: article 1 of the
// Universal Declaration of Human Rights, which is free to use, and sentences
// written for this test. What they say does not matter, that they stay the
// same does.
var samples = []struct {
	lang, text, sum string
	bench           bool
}{
	{"english", "All human beings are born free and equal in dignity and rights. They are endowed with reason and conscience and should act towards one another in a spirit of brotherhood. The server keeps its data in one file, and version 3.54.1 doesn't change that.", "f0772d5a8a6ad7c8", true},
	{"chinese", "人人生而自由，在尊严和权利上一律平等。他们赋有理性和良心，并应以兄弟关系的精神相对待。数据库把所有内容存在一个文件里，2026年发布的版本第5条规定，iPhone手机壳也能搜到。", "c6a83999351c4b39", true},
	{"traditional", "人人生而自由，在尊嚴和權利上一律平等。他們賦有理性和良心，並應以兄弟關係的精神互相對待。臺北101後面的麵店裡，錢鍾書看著項鍊，回覆說計畫沒變。", "f96ef2b7adb101cf", false},
	{"japanese", "すべての人間は、生まれながらにして自由であり、かつ、尊厳と権利とについて平等である。人間は、理性と良心とを授けられており、互いに同胞の精神をもって行動しなければならない。㈱サンプルのコーヒーは３５０円、ﾊﾞｽ停の前。霞ヶ関の三ヵ月、ヶ゙とヵ゙、髙橋さんと山﨑さん。", "7b947c658bd86f34", false},
	{"korean", "모든 인간은 태어날 때부터 자유로우며 그 존엄과 권리에 있어 동등하다. 인간은 천부적으로 이성과 양심을 부여받았으며 서로 형제애의 정신으로 행동하여야 한다. ㅋㅋ", "05f741bcef1b805c", false},
	{"thai", "มนุษย์ทั้งหลายเกิดมามีอิสระและเสมอภาคกันในเกียรติศักดิ์และสิทธิ ต่างมีเหตุผลและมโนธรรม และควรปฏิบัติต่อกันด้วยเจตนารมณ์แห่งภราดรภาพ น้ำ ปี ๒๕๖๙", "2492af549b1a5242", false},
	{"lao", "ມະນຸດທຸກຄົນເກີດມາມີກຽດສັກສີ, ສິດທິ, ເສລີພາບ ແລະ ຄວາມສະເໝີພາບເທົ່າທຽມກັນ. ນ້ຳ", "888fa2888ecdd954", false},
	{"khmer", "មនុស្សទាំងអស់ កើតមកមានសេរីភាព និងសមភាព ក្នុងផ្នែកសេចក្ដីថ្លៃថ្នូរនិងសិទ្ធិ។", "a1c07c5d3fd4721c", false},
	{"burmese", "လူတိုင်းသည် တူညီ လွတ်လပ်သော ဂုဏ်သိက္ခာဖြင့် လည်းကောင်း၊ တူညီလွတ်လပ်သော အခွင့်အရေးများဖြင့် လည်းကောင်း၊ မွေးဖွားလာသူများ ဖြစ်သည်။ သူ့ကုိ ကုိး ပူီ။", "f9c5c0a8e3ebf4d3", false},
	{"malayalam", "അവൻ എന്റെ വീട്ടിൽ വന്നു. അവന്‍ എൻ്റെ കൂട്ടുകാരനാണ്, എന്‍റെ കേരളത്തില്‍ അവർ കൎമ്മം ചെയ്തു.", "e94ef606a9135d09", false},
	{"hindi", "सभी मनुष्यों को गौरव और अधिकारों के मामले में जन्मजात स्वतन्त्रता और समानता प्राप्त है। उन्हें बुद्धि और अन्तरात्मा की देन प्राप्त है और परस्पर उन्हें भाईचारे के भाव से बर्ताव करना चाहिए। चाँद की ज़रूरत २०२६ में।", "634e757b9ebc987e", true},
	{"bengali", "সমস্ত মানুষ স্বাধীনভাবে সমান মর্যাদা এবং অধিকার নিয়ে জন্মগ্রহণ করে। তাঁদের বিবেক এবং বুদ্ধি আছে; সুতরাং সকলেরই একে অপরের প্রতি ভ্রাতৃত্বসুলভ মনোভাব নিয়ে আচরণ করা উচিত।", "d427a2659cdbb542", false},
	{"tamil", "மனிதப் பிறிவியினர் சகலரும் சுதந்திரமாகவே பிறக்கின்றனர்; அவர்கள் மதிப்பிலும், உரிமைகளிலும் சமமானவர்கள், அவர்கள் நியாயத்தையும் மனச்சாட்சியையும் இயற்பண்பாகப் பெற்றவர்கள்.", "984ed48591389240", false},
	{"telugu", "ప్రతిపత్తిస్వత్వముల విషయమున మానవులెల్లరును జన్మతః స్వతంత్రులును సమానులును నగుదురు.", "ac09f11baefefb61", false},
	{"arabic", "يولد جميع الناس أحراراً متساوين في الكرامة والحقوق. وقد وهبوا عقلاً وضميراً وعليهم أن يعامل بعضهم بعضاً بروح الإخاء. مُحَمَّدﷺ في سنة ٢٠٢٦.", "70a476009b71e183", false},
	{"persian", "تمام افراد بشر آزاد به دنیا می‌آیند و از لحاظ حیثیت و حقوق با هم برابرند. همه دارای عقل و وجدان می‌باشند و خانهٔ من ۱۲ کتاب دارد.", "c7636c0df25a338d", false},
	{"urdu", "تمام انسان آزاد اور حقوق و عزت کے اعتبار سے برابر پیدا ہوئے ہیں۔ انہیں ضمیر اور عقل ودیعت ہوئی ہے۔", "21b89ebd7a269ec8", false},
	{"hebrew", "כל בני האדם נולדו בני חורין ושווים בערכם ובזכויותיהם. כולם חוננו בתבונה ובמצפון. שָׁלוֹם צה״ל", "f3ceec94f049a3cd", false},
	{"russian", "Все люди рождаются свободными и равными в своем достоинстве и правах. Они наделены разумом и совестью и должны поступать в отношении друг друга в духе братства. Ёжик и йод, моско́вский театр № 5.", "a058c7bd7610ca27", true},
	{"ukrainian", "Всі люди народжуються вільними і рівними у своїй гідності та правах. Вони наділені розумом і совістю. М'ята, ґанок, їжак.", "1e8f8eb4f1a57b6e", false},
	{"greek", "Όλοι οι άνθρωποι γεννιούνται ελεύθεροι και ίσοι στην αξιοπρέπεια και τα δικαιώματα. Είναι προικισμένοι με λογική και συνείδηση.", "7276bfffee94fb9e", false},
	{"vietnamese", "Tất cả mọi người sinh ra đều được tự do và bình đẳng về nhân phẩm và quyền lợi. Mọi con người đều được tạo hoá ban cho lý trí và lương tâm.", "d8489b8f14fcd9a9", false},
	{"turkish", "Bütün insanlar hür, haysiyet ve haklar bakımından eşit doğarlar. Akıl ve vicdana sahiptirler. İstanbul'da ILIK.", "5c3c5cac2aab8581", false},
	{"polish", "Wszyscy ludzie rodzą się wolni i równi pod względem swej godności i swych praw. Są oni obdarzeni rozumem i sumieniem. Łódź.", "80ee40fa080f5c19", false},
	{"german", "Alle Menschen sind frei und gleich an Würde und Rechten geboren. Sie sind mit Vernunft und Gewissen begabt. Große Straße, STRASSE.", "487633bf1a84932a", false},
	{"french", "Tous les êtres humains naissent libres et égaux en dignité et en droits. Ils sont doués de raison et de conscience. L'œuvre, ﬁn.", "1ef4bb7625589a1d", false},
	{"spanish", "Todos los seres humanos nacen libres e iguales en dignidad y derechos. ¿Mañana, 1º piso?", "ec886937bc26ed8b", false},
	{"georgian", "ყველა ადამიანი იბადება თავისუფალი და თანასწორი თავისი ღირსებითა და უფლებებით. ᲡᲐᲥᲐᲠᲗᲕᲔᲚᲝ", "a8bb408da7d91da8", false},
	{"armenian", "Բոլոր մարդիկ ծնվում են ազատ ու հավասար՝ իրենց արժանապատվությամբ և իրավունքներով։", "3b4730c078ccb565", false},
	{"amharic", "የሰው ልጅ ሁሉ ሲወለድ ነጻና በክብርና በመብትም እኩልነት ያለው ነው።", "556cd55c5c438685", false},
	{"tibetan", "འགྲོ་བ་མིའི་རིགས་རྒྱུད་ཡོངས་ལ་སྐྱེས་ཙམ་ཉིད་ནས་ཆེ་མཐོངས་དང༌། ཐོབ་ཐངགི་རང་དབང་འདྲ་མཉམ་དུ་ཡོད་ལ།", "72d03e2e57bca83e", false},
	{"mixed", "Go 1.27 的 SQLite 驅動 v0.13.1：①install ②운영 ③運用、m²・㎏・½、𝐁𝐨𝐥𝐝、ﬁle、foo\u200Bbar、葛\U000E0100城、か\u3099ぎ、и\u0306од、1️⃣👨‍👩‍👧、\uE001\xE4\xBA坏", "e721299752b0617c", false},
}
