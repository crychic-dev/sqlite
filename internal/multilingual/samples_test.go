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
	{"english", "All human beings are born free and equal in dignity and rights. They are endowed with reason and conscience and should act towards one another in a spirit of brotherhood. The server keeps its data in one file, and version 3.54.1 doesn't change that.", "e77bc93029d56f5a", true},
	{"chinese", "人人生而自由，在尊严和权利上一律平等。他们赋有理性和良心，并应以兄弟关系的精神相对待。数据库把所有内容存在一个文件里，2026年发布的版本第5条规定，iPhone手机壳也能搜到。", "a25716173c4487ea", true},
	{"traditional", "人人生而自由，在尊嚴和權利上一律平等。他們賦有理性和良心，並應以兄弟關係的精神互相對待。臺北101後面的麵店裡，錢鍾書看著項鍊，回覆說計畫沒變。", "55c6bebb7213b44d", false},
	{"japanese", "すべての人間は、生まれながらにして自由であり、かつ、尊厳と権利とについて平等である。人間は、理性と良心とを授けられており、互いに同胞の精神をもって行動しなければならない。㈱サンプルのコーヒーは３５０円、ﾊﾞｽ停の前。", "04922c0145a2c624", false},
	{"korean", "모든 인간은 태어날 때부터 자유로우며 그 존엄과 권리에 있어 동등하다. 인간은 천부적으로 이성과 양심을 부여받았으며 서로 형제애의 정신으로 행동하여야 한다. ㅋㅋ", "717ec3927e4e7cbb", false},
	{"thai", "มนุษย์ทั้งหลายเกิดมามีอิสระและเสมอภาคกันในเกียรติศักดิ์และสิทธิ ต่างมีเหตุผลและมโนธรรม และควรปฏิบัติต่อกันด้วยเจตนารมณ์แห่งภราดรภาพ น้ำ ปี ๒๕๖๙", "5de1146c8dce5080", false},
	{"lao", "ມະນຸດທຸກຄົນເກີດມາມີກຽດສັກສີ, ສິດທິ, ເສລີພາບ ແລະ ຄວາມສະເໝີພາບເທົ່າທຽມກັນ. ນ້ຳ", "8d9aaa24f83f1cdb", false},
	{"khmer", "មនុស្សទាំងអស់ កើតមកមានសេរីភាព និងសមភាព ក្នុងផ្នែកសេចក្ដីថ្លៃថ្នូរនិងសិទ្ធិ។", "ac2484ba145f4099", false},
	{"burmese", "လူတိုင်းသည် တူညီ လွတ်လပ်သော ဂုဏ်သိက္ခာဖြင့် လည်းကောင်း၊ တူညီလွတ်လပ်သော အခွင့်အရေးများဖြင့် လည်းကောင်း၊ မွေးဖွားလာသူများ ဖြစ်သည်။", "08868f5b70b89335", false},
	{"hindi", "सभी मनुष्यों को गौरव और अधिकारों के मामले में जन्मजात स्वतन्त्रता और समानता प्राप्त है। उन्हें बुद्धि और अन्तरात्मा की देन प्राप्त है और परस्पर उन्हें भाईचारे के भाव से बर्ताव करना चाहिए। चाँद की ज़रूरत २०२६ में।", "ef8ecb203e0fd3ea", true},
	{"bengali", "সমস্ত মানুষ স্বাধীনভাবে সমান মর্যাদা এবং অধিকার নিয়ে জন্মগ্রহণ করে। তাঁদের বিবেক এবং বুদ্ধি আছে; সুতরাং সকলেরই একে অপরের প্রতি ভ্রাতৃত্বসুলভ মনোভাব নিয়ে আচরণ করা উচিত।", "15f00ff41a9e48fb", false},
	{"tamil", "மனிதப் பிறிவியினர் சகலரும் சுதந்திரமாகவே பிறக்கின்றனர்; அவர்கள் மதிப்பிலும், உரிமைகளிலும் சமமானவர்கள், அவர்கள் நியாயத்தையும் மனச்சாட்சியையும் இயற்பண்பாகப் பெற்றவர்கள்.", "879787798a1d11b7", false},
	{"telugu", "ప్రతిపత్తిస్వత్వముల విషయమున మానవులెల్లరును జన్మతః స్వతంత్రులును సమానులును నగుదురు.", "0cb8bac6b48fdbb6", false},
	{"arabic", "يولد جميع الناس أحراراً متساوين في الكرامة والحقوق. وقد وهبوا عقلاً وضميراً وعليهم أن يعامل بعضهم بعضاً بروح الإخاء. مُحَمَّدﷺ في سنة ٢٠٢٦.", "2300d2eac117f23f", false},
	{"persian", "تمام افراد بشر آزاد به دنیا می‌آیند و از لحاظ حیثیت و حقوق با هم برابرند. همه دارای عقل و وجدان می‌باشند و خانهٔ من ۱۲ کتاب دارد.", "2a244bc8d394cce7", false},
	{"urdu", "تمام انسان آزاد اور حقوق و عزت کے اعتبار سے برابر پیدا ہوئے ہیں۔ انہیں ضمیر اور عقل ودیعت ہوئی ہے۔", "8510201f9d527db8", false},
	{"hebrew", "כל בני האדם נולדו בני חורין ושווים בערכם ובזכויותיהם. כולם חוננו בתבונה ובמצפון. שָׁלוֹם צה״ל", "5d8675a992be36b1", false},
	{"russian", "Все люди рождаются свободными и равными в своем достоинстве и правах. Они наделены разумом и совестью и должны поступать в отношении друг друга в духе братства. Ёжик и йод, моско́вский театр № 5.", "23b8018d57e61819", true},
	{"ukrainian", "Всі люди народжуються вільними і рівними у своїй гідності та правах. Вони наділені розумом і совістю. М'ята, ґанок, їжак.", "499602b796c1a905", false},
	{"greek", "Όλοι οι άνθρωποι γεννιούνται ελεύθεροι και ίσοι στην αξιοπρέπεια και τα δικαιώματα. Είναι προικισμένοι με λογική και συνείδηση.", "76ab407cc209c614", false},
	{"vietnamese", "Tất cả mọi người sinh ra đều được tự do và bình đẳng về nhân phẩm và quyền lợi. Mọi con người đều được tạo hoá ban cho lý trí và lương tâm.", "2140dfb99c399b51", false},
	{"turkish", "Bütün insanlar hür, haysiyet ve haklar bakımından eşit doğarlar. Akıl ve vicdana sahiptirler. İstanbul'da ILIK.", "45f8f6eda78f7884", false},
	{"polish", "Wszyscy ludzie rodzą się wolni i równi pod względem swej godności i swych praw. Są oni obdarzeni rozumem i sumieniem. Łódź.", "82f0c0c512a6b24e", false},
	{"german", "Alle Menschen sind frei und gleich an Würde und Rechten geboren. Sie sind mit Vernunft und Gewissen begabt. Große Straße, STRASSE.", "a21186ebd8547a63", false},
	{"french", "Tous les êtres humains naissent libres et égaux en dignité et en droits. Ils sont doués de raison et de conscience. L'œuvre, ﬁn.", "89c258e34d89343a", false},
	{"spanish", "Todos los seres humanos nacen libres e iguales en dignidad y derechos. ¿Mañana, 1º piso?", "2972416821495831", false},
	{"georgian", "ყველა ადამიანი იბადება თავისუფალი და თანასწორი თავისი ღირსებითა და უფლებებით. ᲡᲐᲥᲐᲠᲗᲕᲔᲚᲝ", "29fb457ff5302d99", false},
	{"armenian", "Բոլոր մարդիկ ծնվում են ազատ ու հավասար՝ իրենց արժանապատվությամբ և իրավունքներով։", "8d63a1d32f7f7bdb", false},
	{"amharic", "የሰው ልጅ ሁሉ ሲወለድ ነጻና በክብርና በመብትም እኩልነት ያለው ነው።", "b4c7e0c60fd98620", false},
	{"tibetan", "འགྲོ་བ་མིའི་རིགས་རྒྱུད་ཡོངས་ལ་སྐྱེས་ཙམ་ཉིད་ནས་ཆེ་མཐོངས་དང༌། ཐོབ་ཐངགི་རང་དབང་འདྲ་མཉམ་དུ་ཡོད་ལ།", "76fd0c9684b8d57d", false},
	{"mixed", "Go 1.27 的 SQLite 驅動 v0.13.1：①install ②운영 ③運用、m²・㎏・½、𝐁𝐨𝐥𝐝、ﬁle、foo\u200Bbar、葛\U000E0100城、か\u3099ぎ、и\u0306од、1️⃣👨‍👩‍👧、\uE001\xE4\xBA坏", "c913899e8a9a5cfe", false},
}
